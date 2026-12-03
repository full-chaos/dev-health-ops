//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// Throwaway exec proof of SIZE-13902-13 call S (CHAOS-13902 method (B); PLAN-13902-38-15 s2 / s4, PLAN-13902-38-16 (ii)): not for merge.
// f18Size = SIZE-13902-13 (12 statements: depth 1..4 of the sets run / stmt2 / stmt6) with the org prefix swapped (sha256 pinned).
// The Go side builds every cell constant itself (the same arithmetic) and lets ClickHouse only compare UUIDs, so the cells of the
// SQL text are checked against an independent derivation.
const f18SizeSHA256 = "e068c8d1280a1d53b71844bb17d0c86edde5d5159f789d8af755b8f247dba819"

const f18Size = `-- SIZE-13902-13: call S of CHAOS-13902 method (B) (PLAN-13902-38-15 s2 / s4, PLAN-13902-38-16 (ii)). ClickHouse, SELECT only, numbers
--   only (cell indices of OUR constants, counts, bytes; no repo id, no run id, no hash of an id). Lane l13902-39 (lead fcsup),
--   2026-12-03. Prod: NOT EXECUTED. = SIZE-13902-12 13cd069fec22 with the cost cap on the org marks of the raw tables
--   (mergeTreeIndex under the prefix + 1 per raw part; acp read-size-13902-12-acp-1 C1).
-- TWELVE statements, one per connector call (cut marker '-- stmtN ' with the space), each <= 14,000 chars: stmt1-3 = depth D 1 of
--   the sets run / stmt2 / stmt6, stmt4-6 = D 2, stmt7-9 = D 3, stmt10-12 = D 4. pm runs stmt1-3 first; a deeper call of a set only
--   when the hand-off rule (CALLS-HANDOFF-13902-13) names it. Each call's out goes to its own 0600 file.

-- stmt1 SIZE-13902-13 call S, set run, depth D 1: one statement, no SET, numbers only.
--   Tables: test_suite_results, testops_test_metrics_daily (raw: test_suite_results). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 102 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('test_suite_results')) + sumIf(marks, table NOT IN ('test_suite_results'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('test_suite_results')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(102) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'run' AS set_name, toUInt64(1) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 AS cell FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt2 SIZE-13902-13 call S, set stmt2, depth D 1: one statement, no SET, numbers only.
--   Tables: ci_pipeline_runs, cicd_metrics_daily, testops_pipeline_metrics_daily, testops_pipeline_stability, testops_quality_drag, testops_release_confidence (raw: ci_pipeline_runs). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 178 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('ci_pipeline_runs')) + sumIf(marks, table NOT IN ('ci_pipeline_runs'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(178) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'stmt2' AS set_name, toUInt64(1) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 AS cell FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt3 SIZE-13902-13 call S, set stmt6, depth D 1: one statement, no SET, numbers only.
--   Tables: ci_pipeline_runs, coverage_snapshots, testops_coverage_metrics_daily (raw: ci_pipeline_runs, coverage_snapshots). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 100 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0)
   + ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('ci_pipeline_runs', 'coverage_snapshots')) + sumIf(marks, table NOT IN ('ci_pipeline_runs', 'coverage_snapshots'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0),
   ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(100) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'stmt6' AS set_name, toUInt64(1) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 AS cell FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS b, toUInt64(0) AS mk, count() AS cn, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS cb, toUInt64(0) AS cm
          FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, count() AS cm
          FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt4 SIZE-13902-13 call S, set run, depth D 2: one statement, no SET, numbers only.
--   Tables: test_suite_results, testops_test_metrics_daily (raw: test_suite_results). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 102 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('test_suite_results')) + sumIf(marks, table NOT IN ('test_suite_results'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('test_suite_results')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(102) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'run' AS set_name, toUInt64(2) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 16 + a2 AS cell FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt5 SIZE-13902-13 call S, set stmt2, depth D 2: one statement, no SET, numbers only.
--   Tables: ci_pipeline_runs, cicd_metrics_daily, testops_pipeline_metrics_daily, testops_pipeline_stability, testops_quality_drag, testops_release_confidence (raw: ci_pipeline_runs). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 178 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('ci_pipeline_runs')) + sumIf(marks, table NOT IN ('ci_pipeline_runs'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(178) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'stmt2' AS set_name, toUInt64(2) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 16 + a2 AS cell FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt6 SIZE-13902-13 call S, set stmt6, depth D 2: one statement, no SET, numbers only.
--   Tables: ci_pipeline_runs, coverage_snapshots, testops_coverage_metrics_daily (raw: ci_pipeline_runs, coverage_snapshots). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 100 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0)
   + ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('ci_pipeline_runs', 'coverage_snapshots')) + sumIf(marks, table NOT IN ('ci_pipeline_runs', 'coverage_snapshots'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0),
   ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(100) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'stmt6' AS set_name, toUInt64(2) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 16 + a2 AS cell FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS b, toUInt64(0) AS mk, count() AS cn, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS cb, toUInt64(0) AS cm
          FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, count() AS cm
          FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt7 SIZE-13902-13 call S, set run, depth D 3: one statement, no SET, numbers only.
--   Tables: test_suite_results, testops_test_metrics_daily (raw: test_suite_results). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 102 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('test_suite_results')) + sumIf(marks, table NOT IN ('test_suite_results'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('test_suite_results')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(102) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'run' AS set_name, toUInt64(3) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 256 + a2 * 16 + a3 AS cell FROM (
    SELECT *, intDiv(toUInt64(u2 - x2), 16) AS s3, intDiv(toUInt64(v2 - y2), 16) AS t3,
      arrayMap(k -> concat(leftPad(lower(hex(x2 + s3 * k)), 16, '0'), leftPad(lower(hex(y2 + t3 * k)), 16, '0')), range(1, 16)) AS z3,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z3)) AS a3,
      x2 + s3 * a3 AS x3, y2 + t3 * a3 AS y3, if(a3 = 15, u2, x3 + s3) AS u3, if(a3 = 15, v2, y3 + t3) AS v3
    FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt8 SIZE-13902-13 call S, set stmt2, depth D 3: one statement, no SET, numbers only.
--   Tables: ci_pipeline_runs, cicd_metrics_daily, testops_pipeline_metrics_daily, testops_pipeline_stability, testops_quality_drag, testops_release_confidence (raw: ci_pipeline_runs). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 178 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('ci_pipeline_runs')) + sumIf(marks, table NOT IN ('ci_pipeline_runs'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(178) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'stmt2' AS set_name, toUInt64(3) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 256 + a2 * 16 + a3 AS cell FROM (
    SELECT *, intDiv(toUInt64(u2 - x2), 16) AS s3, intDiv(toUInt64(v2 - y2), 16) AS t3,
      arrayMap(k -> concat(leftPad(lower(hex(x2 + s3 * k)), 16, '0'), leftPad(lower(hex(y2 + t3 * k)), 16, '0')), range(1, 16)) AS z3,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z3)) AS a3,
      x2 + s3 * a3 AS x3, y2 + t3 * a3 AS y3, if(a3 = 15, u2, x3 + s3) AS u3, if(a3 = 15, v2, y3 + t3) AS v3
    FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt9 SIZE-13902-13 call S, set stmt6, depth D 3: one statement, no SET, numbers only.
--   Tables: ci_pipeline_runs, coverage_snapshots, testops_coverage_metrics_daily (raw: ci_pipeline_runs, coverage_snapshots). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 100 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0)
   + ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('ci_pipeline_runs', 'coverage_snapshots')) + sumIf(marks, table NOT IN ('ci_pipeline_runs', 'coverage_snapshots'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0),
   ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(100) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'stmt6' AS set_name, toUInt64(3) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 256 + a2 * 16 + a3 AS cell FROM (
    SELECT *, intDiv(toUInt64(u2 - x2), 16) AS s3, intDiv(toUInt64(v2 - y2), 16) AS t3,
      arrayMap(k -> concat(leftPad(lower(hex(x2 + s3 * k)), 16, '0'), leftPad(lower(hex(y2 + t3 * k)), 16, '0')), range(1, 16)) AS z3,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z3)) AS a3,
      x2 + s3 * a3 AS x3, y2 + t3 * a3 AS y3, if(a3 = 15, u2, x3 + s3) AS u3, if(a3 = 15, v2, y3 + t3) AS v3
    FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS b, toUInt64(0) AS mk, count() AS cn, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS cb, toUInt64(0) AS cm
          FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, count() AS cm
          FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt10 SIZE-13902-13 call S, set run, depth D 4: one statement, no SET, numbers only.
--   Tables: test_suite_results, testops_test_metrics_daily (raw: test_suite_results). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 102 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('test_suite_results')) + sumIf(marks, table NOT IN ('test_suite_results'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('test_suite_results')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(102) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'run' AS set_name, toUInt64(4) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 4096 + a2 * 256 + a3 * 16 + a4 AS cell FROM (
    SELECT *, intDiv(toUInt64(u3 - x3), 16) AS s4, intDiv(toUInt64(v3 - y3), 16) AS t4,
      arrayMap(k -> concat(leftPad(lower(hex(x3 + s4 * k)), 16, '0'), leftPad(lower(hex(y3 + t4 * k)), 16, '0')), range(1, 16)) AS z4,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z4)) AS a4,
      x3 + s4 * a4 AS x4, y3 + t4 * a4 AS y4, if(a4 = 15, u3, x4 + s4) AS u4, if(a4 = 15, v3, y4 + t4) AS v4
    FROM (
    SELECT *, intDiv(toUInt64(u2 - x2), 16) AS s3, intDiv(toUInt64(v2 - y2), 16) AS t3,
      arrayMap(k -> concat(leftPad(lower(hex(x2 + s3 * k)), 16, '0'), leftPad(lower(hex(y2 + t3 * k)), 16, '0')), range(1, 16)) AS z3,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z3)) AS a3,
      x2 + s3 * a3 AS x3, y2 + t3 * a3 AS y3, if(a3 = 15, u2, x3 + s3) AS u3, if(a3 = 15, v2, y3 + t3) AS v3
    FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt11 SIZE-13902-13 call S, set stmt2, depth D 4: one statement, no SET, numbers only.
--   Tables: ci_pipeline_runs, cicd_metrics_daily, testops_pipeline_metrics_daily, testops_pipeline_stability, testops_quality_drag, testops_release_confidence (raw: ci_pipeline_runs). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 178 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('ci_pipeline_runs')) + sumIf(marks, table NOT IN ('ci_pipeline_runs'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(178) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'stmt2' AS set_name, toUInt64(4) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 4096 + a2 * 256 + a3 * 16 + a4 AS cell FROM (
    SELECT *, intDiv(toUInt64(u3 - x3), 16) AS s4, intDiv(toUInt64(v3 - y3), 16) AS t4,
      arrayMap(k -> concat(leftPad(lower(hex(x3 + s4 * k)), 16, '0'), leftPad(lower(hex(y3 + t4 * k)), 16, '0')), range(1, 16)) AS z4,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z4)) AS a4,
      x3 + s4 * a4 AS x4, y3 + t4 * a4 AS y4, if(a4 = 15, u3, x4 + s4) AS u4, if(a4 = 15, v3, y4 + t4) AS v4
    FROM (
    SELECT *, intDiv(toUInt64(u2 - x2), 16) AS s3, intDiv(toUInt64(v2 - y2), 16) AS t3,
      arrayMap(k -> concat(leftPad(lower(hex(x2 + s3 * k)), 16, '0'), leftPad(lower(hex(y2 + t3 * k)), 16, '0')), range(1, 16)) AS z3,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z3)) AS a3,
      x2 + s3 * a3 AS x3, y2 + t3 * a3 AS y3, if(a3 = 15, u2, x3 + s3) AS u3, if(a3 = 15, v2, y3 + t3) AS v3
    FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';

-- stmt12 SIZE-13902-13 call S, set stmt6, depth D 4: one statement, no SET, numbers only.
--   Tables: ci_pipeline_runs, coverage_snapshots, testops_coverage_metrics_daily (raw: ci_pipeline_runs, coverage_snapshots). Every version, no FINAL. Out: one row per non-empty cell.
--   Cells: depth 1 = the 16 intervals of the C_h (rc) in ClickHouse UUID order; depth i + 1 = the 16 intervals of the 15
--   constants that cut the depth-i cell in equal steps of BOTH UUID halves; cell = the sum of a_i x 16^(D - i).
--   Per cell: rows, bytes (byteSize of the named columns), marks, repos, max_repo_bytes, heavy_n (repos with bytes x 10 >= budget),
--   over_budget, repo_over; set_over = set bytes > budget; budget = u_limit(Kc / 100) x 8 / 15, paper Kc 100 (INFO).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x 8192 x (the org marks of the raw tables (mergeTreeIndex, prefix) + 1 per
--   raw part + the stored tables' marks) + P)) + 3 x (marks + 1 per raw part) + 4 x (2P + 1) + 1), P = the active parts.
--   Mark ORG-1: one org under the prefix in the index marks of each raw table, else STOP-ORG-MARKS (0 orgs too). Memory gate: 512 x max_rows_to_group_by + B < 1 GiB, the group cap set with
--   overflow mode throw, max_threads 1 (the SETTINGS clause), else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  [0, 1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640] AS l1s,
  [0, 9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968] AS l2s,
  [1152921504606846976, 2305843009213693952, 3458764513820540928, 4611686018427387904, 5764607523034234880, 6917529027641081856, 8070450532247928832, 9223372036854775808, 10376293541461622784, 11529215046068469760, 12682136550675316736, 13835058055282163712, 14987979559889010688, 16140901064495857664, 17293822569102704640, 18446744073709551615] AS h1s,
  [9511602413006487552, 9799832789158199296, 10088063165309911040, 10376293541461622784, 10664523917613334528, 10952754293765046272, 11240984669916758016, 11529215046068469760, 11817445422220181504, 12105675798371893248, 12393906174523604992, 12682136550675316736, 12970366926827028480, 13258597302978740224, 13546827679130451968, 18446744073709551615] AS h2s,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0)
   + ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk,
  (SELECT (n_rep * (intDiv(5 * (2 * 8192 * (org_mk + countIf(table IN ('ci_pipeline_runs', 'coverage_snapshots')) + sumIf(marks, table NOT IN ('ci_pipeline_runs', 'coverage_snapshots'))) + count()) + 3, 4)
     + 3 * sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 4 * (2 * count() + 1) + 1), count())
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  [ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0),
   ifNull((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0), 0)] AS om,
  (SELECT throwIf(arrayExists(x -> x != 1, om), 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (512 * getSetting('max_rows_to_group_by') + 402653184 >= 1073741824 OR getSetting('max_rows_to_group_by') = 0
     OR getSetting('group_by_overflow_mode') != 'throw' OR getSetting('max_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT count() FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0)
   + (SELECT count() FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) AS org_rows,
  toUInt64(100) AS kc,
  intDiv(intDiv(67108863900, kc) * 8, 15) AS budget
SELECT 'stmt6' AS set_name, toUInt64(4) AS d, g.gc AS cell, g.gn AS rows, g.gb AS bytes, g.gm AS marks, g.gr AS repos,
  g.gx AS max_repo_bytes, g.gh AS heavy_n, toUInt8(g.gb > budget) AS over_budget, toUInt8(g.gx > budget) AS repo_over,
  toUInt8(sum(g.gb) OVER () > budget) AS set_over, count() OVER () AS n_cells, sum(g.gn) OVER () AS cover_rows, org_rows,
  sum(g.gcn) OVER () AS cs_rows, sum(g.gcb) OVER () AS cs_bytes, sum(g.gcm) OVER () AS cs_marks, tupleElement(pm, 2) AS active_parts,
  arraySum(om) AS org_marks_n, kc, budget, read_rows_cap, toString(cityHash64(hostName()) % 1000) AS replica_tag,
  toString(now('UTC')) AS read_at
FROM (
  SELECT cell AS gc, sum(rn) AS gn, sum(rb) AS gb, sum(rm) AS gm, countIf(rn > 0) AS gr, max(rb) AS gx, countIf(rb * 10 >= budget) AS gh,
    sum(rcn) AS gcn, sum(rcb) AS gcb, sum(rcm) AS gcm
  FROM (SELECT *, a1 * 4096 + a2 * 256 + a3 * 16 + a4 AS cell FROM (
    SELECT *, intDiv(toUInt64(u3 - x3), 16) AS s4, intDiv(toUInt64(v3 - y3), 16) AS t4,
      arrayMap(k -> concat(leftPad(lower(hex(x3 + s4 * k)), 16, '0'), leftPad(lower(hex(y3 + t4 * k)), 16, '0')), range(1, 16)) AS z4,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z4)) AS a4,
      x3 + s4 * a4 AS x4, y3 + t4 * a4 AS y4, if(a4 = 15, u3, x4 + s4) AS u4, if(a4 = 15, v3, y4 + t4) AS v4
    FROM (
    SELECT *, intDiv(toUInt64(u2 - x2), 16) AS s3, intDiv(toUInt64(v2 - y2), 16) AS t3,
      arrayMap(k -> concat(leftPad(lower(hex(x2 + s3 * k)), 16, '0'), leftPad(lower(hex(y2 + t3 * k)), 16, '0')), range(1, 16)) AS z3,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z3)) AS a3,
      x2 + s3 * a3 AS x3, y2 + t3 * a3 AS y3, if(a3 = 15, u2, x3 + s3) AS u3, if(a3 = 15, v2, y3 + t3) AS v3
    FROM (
    SELECT *, intDiv(toUInt64(u1 - x1), 16) AS s2, intDiv(toUInt64(v1 - y1), 16) AS t2,
      arrayMap(k -> concat(leftPad(lower(hex(x1 + s2 * k)), 16, '0'), leftPad(lower(hex(y1 + t2 * k)), 16, '0')), range(1, 16)) AS z2,
      toUInt64(arrayCount(w -> r >= toUUID(concat(substring(w, 1, 8), '-', substring(w, 9, 4), '-', substring(w, 13, 4), '-', substring(w, 17, 4), '-',
        substring(w, 21, 12))), z2)) AS a2,
      x1 + s2 * a2 AS x2, y1 + t2 * a2 AS y2, if(a2 = 15, u1, x2 + s2) AS u2, if(a2 = 15, v1, y2 + t2) AS v2
    FROM (
    SELECT *, toUInt64(arrayCount(c -> r >= c, rc)) AS a1, arrayElement(l1s, a1 + 1) AS x1, arrayElement(l2s, a1 + 1) AS y1,
      arrayElement(h1s, a1 + 1) AS u1, arrayElement(h2s, a1 + 1) AS v1
    FROM (
      SELECT repo_id AS r, sum(n) AS rn, sum(b) AS rb, sum(mk) AS rm, sum(cn) AS rcn, sum(cb) AS rcb, sum(cm) AS rcm FROM (
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS b, toUInt64(0) AS mk, count() AS cn, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS cb, toUInt64(0) AS cm
          FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, count() AS n, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b, toUInt64(0) AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, toUInt64(0) AS cm
          FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
        UNION ALL
        SELECT repo_id, toUInt64(0) AS n, toUInt64(0) AS b, count() AS mk, toUInt64(0) AS cn, toUInt64(0) AS cb, count() AS cm
          FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY repo_id
      ) GROUP BY repo_id
    )
    )
    )
    )
  ))
  GROUP BY cell
) AS g
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY cell
SETTINGS max_threads = 1, max_rows_to_group_by = 100000, group_by_overflow_mode = 'throw';
`

type f18Set struct {
	name         string
	raws, stores []string
	kc           uint64
}

var f18Sets = []f18Set{
	{"run", []string{"test_suite_results"}, []string{"testops_test_metrics_daily"}, 102},
	{"stmt2", []string{"ci_pipeline_runs"}, []string{"cicd_metrics_daily", "testops_pipeline_metrics_daily", "testops_pipeline_stability", "testops_quality_drag", "testops_release_confidence"}, 178},
	{"stmt6", []string{"ci_pipeline_runs", "coverage_snapshots"}, []string{"testops_coverage_metrics_daily"}, 100},
}

func f18SetByName(name string) f18Set {
	for _, s := range f18Sets {
		if s.name == name {
			return s
		}
	}
	panic("no call S set " + name)
}

func (s f18Set) tables() []string { return append(append([]string(nil), s.raws...), s.stores...) }

func f18Tables() map[string]bool {
	out := map[string]bool{}
	for _, s := range f18Sets {
		for _, x := range s.tables() {
			out[x] = true
		}
	}
	return out
}

// f18Call = the SIZE-13902-13 statement of a set at depth d (1..4), no ';'.
func f18Call(t *testing.T, set string, d int) string {
	t.Helper()
	idx := map[string]int{"run": 1, "stmt2": 2, "stmt6": 3}[set] + 3*(d-1)
	for _, st := range floor2Split(f18Size) {
		if st.label == fmt.Sprintf("stmt%d", idx) {
			return st.text
		}
	}
	t.Fatalf("SIZE-13902-13: no stmt%d", idx)
	return ""
}

// f18Kc = the call text with the paper Kc swapped (the budget follows it).
func f18Kc(t *testing.T, text string, s f18Set, kc uint64) string {
	t.Helper()
	return f6ReplaceNth(t, text, fmt.Sprintf("toUInt64(%d) AS kc", s.kc), fmt.Sprintf("toUInt64(%d) AS kc", kc), 0, 1)
}

// f18Budget = intDiv(intDiv(67108863900, kc) * 8, 15): u_limit(Kc / 100) x 0.8 / 1.5.
func f18Budget(kc uint64) uint64 { return 67108863900 / kc * 8 / 15 }

// f18H = a UUID as its two halves (the first and the last 16 hex digits of the text).
type f18H struct{ a, b uint64 }

func f18Half(u string) f18H {
	h := strings.ReplaceAll(u, "-", "")
	a, err := strconv.ParseUint(h[:16], 16, 64)
	if err != nil {
		panic(err)
	}
	b, err := strconv.ParseUint(h[16:], 16, 64)
	if err != nil {
		panic(err)
	}
	return f18H{a, b}
}

func (h f18H) uuid() string {
	x := fmt.Sprintf("%016x%016x", h.a, h.b)
	return x[:8] + "-" + x[8:12] + "-" + x[12:16] + "-" + x[16:20] + "-" + x[20:]
}

// f18Cell1 = the bounds [lo, hi) of depth-1 cell a: the C_h (f17RC) with the zero UUID below and the max UUID above.
func f18Cell1(a uint64) (f18H, f18H) {
	lo, hi := f18H{0, 0}, f18H{^uint64(0), ^uint64(0)}
	if a > 0 {
		lo = f18Half(f17RC[a-1])
	}
	if a < 15 {
		hi = f18Half(f17RC[a])
	}
	return lo, hi
}

// f18Subs = the 15 constants that cut [lo, hi) into the 16 cells of the next depth (equal steps of both halves), and the step.
func f18Subs(lo, hi f18H) ([]f18H, f18H) {
	s := f18H{(hi.a - lo.a) / 16, (hi.b - lo.b) / 16}
	var out []f18H
	for k := uint64(1); k <= 15; k++ {
		out = append(out, f18H{lo.a + s.a*k, lo.b + s.b*k})
	}
	return out, s
}

// f18Next = the bounds of sub-cell a of [lo, hi) (step s); the last sub-cell keeps hi.
func f18Next(lo, hi, s f18H, a uint64) (f18H, f18H) {
	nlo := f18H{lo.a + s.a*a, lo.b + s.b*a}
	if a == 15 {
		return nlo, hi
	}
	return nlo, f18H{nlo.a + s.a, nlo.b + s.b}
}

// f18Lower = the constant that opens the cell path p (a_1 .. a_D).
func f18Lower(p []uint64) f18H {
	lo, hi := f18Cell1(p[0])
	for _, a := range p[1:] {
		_, s := f18Subs(lo, hi)
		lo, hi = f18Next(lo, hi, s, a)
	}
	return lo
}

// f18Plus = h moved by (da, db) (wraps).
func f18Plus(h f18H, da, db int64) string { return f18H{h.a + uint64(da), h.b + uint64(db)}.uuid() }

// f18Count = for each repo, the count of its cut constants <= the repo in ClickHouse UUID order (100 repos per query).
func f18Count(t *testing.T, ctx context.Context, conn driver.Conn, repos []string, cuts [][]string) []uint64 {
	t.Helper()
	var out []uint64
	for i := 0; i < len(repos); i += 100 {
		j := min(i+100, len(repos))
		var rs, cs []string
		for k := i; k < j; k++ {
			rs = append(rs, "'"+repos[k]+"'")
			cs = append(cs, "['"+strings.Join(cuts[k], "', '")+"']")
		}
		q := "WITH [" + strings.Join(rs, ", ") + "] AS rs, [" + strings.Join(cs, ", ") + "] AS cs SELECT arrayMap(i -> toUInt64(arrayCount(c -> toUUID(rs[i]) >= toUUID(c), cs[i])), range(1, length(rs) + 1))"
		var got []uint64
		if err := conn.QueryRow(ctx, q).Scan(&got); err != nil {
			t.Fatalf("UUID compare: %v", err)
		}
		if len(got) != j-i {
			t.Fatalf("UUID compare: %d counts for %d repos", len(got), j-i)
		}
		out = append(out, got...)
	}
	return out
}

// f18Paths = the cell path (a_1 .. a_d) of each repo: Go builds the cut constants, ClickHouse only compares.
func f18Paths(t *testing.T, ctx context.Context, conn driver.Conn, repos []string, d int) map[string][]uint64 {
	t.Helper()
	lo := make([]f18H, len(repos))
	hi := make([]f18H, len(repos))
	paths := make([][]uint64, len(repos))
	for level := 1; level <= d; level++ {
		cuts := make([][]string, len(repos))
		for i := range repos {
			if level == 1 {
				cuts[i] = f17RC[:]
				continue
			}
			subs, _ := f18Subs(lo[i], hi[i])
			for _, c := range subs {
				cuts[i] = append(cuts[i], c.uuid())
			}
		}
		for i, a := range f18Count(t, ctx, conn, repos, cuts) {
			if level == 1 {
				lo[i], hi[i] = f18Cell1(a)
			} else {
				_, s := f18Subs(lo[i], hi[i])
				lo[i], hi[i] = f18Next(lo[i], hi[i], s, a)
			}
			paths[i] = append(paths[i], a)
		}
	}
	out := map[string][]uint64{}
	for i, r := range repos {
		out[r] = paths[i]
	}
	return out
}

// f18Num = the cell index of the first d steps of a path (sum a_i x 16^(d - i)).
func f18Num(p []uint64, d int) uint64 {
	var c uint64
	for _, a := range p[:d] {
		c = c*16 + a
	}
	return c
}

type f18Repo struct{ n, b, m, cn, cb, cm uint64 }

// f18Data = the org rows / bytes (every version) and index marks of each repo over the tables of set s.
func f18Data(t *testing.T, ctx context.Context, conn driver.Conn, s f18Set) map[string]*f18Repo {
	t.Helper()
	out := map[string]*f18Repo{}
	get := func(r string) *f18Repo {
		if out[r] == nil {
			out[r] = &f18Repo{}
		}
		return out[r]
	}
	scan := func(q string, add func(x *f18Repo, n, b uint64)) {
		rows, err := conn.Query(ctx, q)
		if err != nil {
			t.Fatalf("call S data: %v\n%s", err, q)
		}
		defer rows.Close()
		for rows.Next() {
			var r string
			var n, b uint64
			if err := rows.Scan(&r, &n, &b); err != nil {
				t.Fatal(err)
			}
			add(get(r), n, b)
		}
	}
	for _, table := range s.tables() {
		cs := table == "coverage_snapshots"
		scan("SELECT toString(repo_id), count(), sum(byteSize("+strings.Join(f6Pairs[table], ", ")+")) FROM "+table+" WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id",
			func(x *f18Repo, n, b uint64) {
				x.n, x.b = x.n+n, x.b+b
				if cs {
					x.cn, x.cb = x.cn+n, x.cb+b
				}
			})
	}
	for _, table := range s.raws {
		cs := table == "coverage_snapshots"
		scan("SELECT toString(repo_id), count(), toUInt64(0) FROM mergeTreeIndex(currentDatabase(), '"+table+"') WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id",
			func(x *f18Repo, n, _ uint64) {
				x.m += n
				if cs {
					x.cm += n
				}
			})
	}
	return out
}

type f18Cell struct{ rows, bytes, marks, repos, maxb, heavy, cn, cb, cm uint64 }

// f18Compare = the call-S rows of set s at depth d (kc) against the Go cells of the data now (paths at depth >= d): nil or the first miss.
func f18Compare(t *testing.T, rows []map[string]string, s f18Set, d int, kc uint64, data map[string]*f18Repo, paths map[string][]uint64) error {
	t.Helper()
	budget := f18Budget(kc)
	want := map[uint64]f18Cell{}
	var total, totalB, cn, cb, cm uint64
	for r, x := range data {
		c := f18Num(paths[r], d)
		e := want[c]
		e.rows, e.bytes, e.marks, e.cn, e.cb, e.cm = e.rows+x.n, e.bytes+x.b, e.marks+x.m, e.cn+x.cn, e.cb+x.cb, e.cm+x.cm
		if x.n > 0 {
			e.repos++
		}
		e.maxb = max(e.maxb, x.b)
		if x.b*10 >= budget {
			e.heavy++
		}
		want[c] = e
		total, totalB, cn, cb, cm = total+x.n, totalB+x.b, cn+x.cn, cb+x.cb, cm+x.cm
	}
	if len(rows) != len(want) {
		return fmt.Errorf("%d cells, want %d", len(rows), len(want))
	}
	setOver := uint64(0)
	if totalB > budget {
		setOver = 1
	}
	b2u := func(v bool) uint64 {
		if v {
			return 1
		}
		return 0
	}
	prev := int64(-1)
	for _, r := range rows {
		get := func(c string) uint64 { return f6Uint(t, r[c]) }
		c := get("cell")
		e, ok := want[c]
		got := f18Cell{get("rows"), get("bytes"), get("marks"), get("repos"), get("max_repo_bytes"), get("heavy_n"), 0, 0, 0}
		e.cn, e.cb, e.cm = 0, 0, 0
		switch {
		case !ok:
			return fmt.Errorf("cell %d not in the Go cells", c)
		case int64(c) <= prev:
			return fmt.Errorf("cell %d after cell %d (ORDER BY cell)", c, prev)
		case got != e:
			return fmt.Errorf("cell %d: rows / bytes / marks / repos / max_repo_bytes / heavy_n %v, want %v", c, got, e)
		case r["set_name"] != s.name || get("d") != uint64(d):
			return fmt.Errorf("cell %d: set %s d %s", c, r["set_name"], r["d"])
		case get("over_budget") != b2u(e.bytes > budget) || get("repo_over") != b2u(e.maxb > budget) || get("set_over") != setOver:
			return fmt.Errorf("cell %d: over_budget %s repo_over %s set_over %s (budget %d)", c, r["over_budget"], r["repo_over"], r["set_over"], budget)
		case get("n_cells") != uint64(len(want)) || get("cover_rows") != total || get("org_rows") != total:
			return fmt.Errorf("n_cells %s cover_rows %s org_rows %s, want %d %d %d", r["n_cells"], r["cover_rows"], r["org_rows"], len(want), total, total)
		case get("cs_rows") != cn || get("cs_bytes") != cb || get("cs_marks") != cm:
			return fmt.Errorf("cs rows / bytes / marks %s %s %s, want %d %d %d", r["cs_rows"], r["cs_bytes"], r["cs_marks"], cn, cb, cm)
		case get("org_marks_n") != uint64(len(s.raws)) || get("kc") != kc || get("budget") != budget:
			return fmt.Errorf("org_marks_n %s kc %s budget %s, want %d %d %d", r["org_marks_n"], r["kc"], r["budget"], len(s.raws), kc, budget)
		}
		if _, err := strconv.ParseUint(r["replica_tag"], 10, 64); err != nil {
			return fmt.Errorf("replica_tag %q is not a number string", r["replica_tag"])
		}
		prev = int64(c)
	}
	return nil
}

// f18Decide = the hand-off rule (CALLS-HANDOFF-13902-13) on one call-S out of set s at depth d: "OK", "DEEPEN" or "STOP ...".
func f18Decide(t *testing.T, rows []map[string]string, s f18Set, d int) string {
	t.Helper()
	if len(rows) == 0 {
		return "STOP no rows"
	}
	get := func(r map[string]string, c string) uint64 { return f6Uint(t, r[c]) }
	r0 := rows[0]
	switch {
	case get(r0, "cover_rows") != get(r0, "org_rows"):
		return "STOP cover_rows != org_rows"
	case get(r0, "org_marks_n") != uint64(len(s.raws)):
		return "STOP org_marks_n"
	case get(r0, "n_cells") != uint64(len(rows)):
		return "STOP n_cells"
	case s.name == "stmt2" && get(r0, "set_over") == 1:
		return "STOP stmt2 over budget at N 1"
	case s.name == "stmt2" || (s.name == "stmt6" && get(r0, "set_over") == 0):
		return "OK"
	}
	deepen := false
	for _, r := range rows {
		if get(r, "over_budget") == 0 {
			continue
		}
		switch {
		case get(r, "repo_over") == 1:
			return "STOP repo over margin"
		case get(r, "heavy_n") < 2:
			return "STOP over budget by light repos"
		case d == 4:
			return "STOP depth 4 still over"
		}
		deepen = true
	}
	if deepen {
		return "DEEPEN"
	}
	return "OK"
}

// f18One runs one call (client max_threads = threads): rows, query_log (types, read_rows, peak) and the max_threads it ran with.
func f18One(t *testing.T, ctx context.Context, conn driver.Conn, run *f6Run, phase, text string, threads int) ([]map[string]string, f6QL, string, error) {
	t.Helper()
	got, err := run.query(phase, "callS", text, threads, nil)
	comment := run.log[len(run.log)-1].comment
	run.log = run.log[:len(run.log)-1]
	if ferr := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); ferr != nil {
		t.Fatal(ferr)
	}
	q := f6QueryLog(t, ctx, conn, comment)
	var mt string
	if serr := conn.QueryRow(ctx, "SELECT Settings['max_threads'] FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' AND is_initial_query LIMIT 1", comment).Scan(&mt); serr != nil {
		t.Fatalf("%s: query_log Settings: %v", phase, serr)
	}
	return got, q, mt, err
}

// f18Fires: the gate mutants of one call; each must STOP with code 395 before the scan.
func f18Fires(t *testing.T, ctx context.Context, conn driver.Conn, run *f6Run, s f18Set, text string) {
	t.Helper()
	fires := []struct{ name, text, want string }{
		{"COST", f6ReplaceNth(t, text, "(SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE'))", "(SELECT throwIf(read_rows_cap >= 0, 'STOP-COST-GATE'))", 0, 1), "STOP-COST-GATE"},
		{"MEM", f6ReplaceNth(t, text, "512 * getSetting('max_rows_to_group_by')", "1073741824 * getSetting('max_rows_to_group_by')", 0, 1), "STOP-MEM-GATE"},
		{"THREADS", f6ReplaceNth(t, text, "SETTINGS max_threads = 1,", "SETTINGS max_threads = 2,", 0, 1), "STOP-MEM-GATE"},
		{"GROUP-CAP", f6ReplaceNth(t, text, "max_rows_to_group_by = 100000, ", "", 0, 1), "STOP-MEM-GATE"},
		{"OVERFLOW", f6ReplaceNth(t, text, "group_by_overflow_mode = 'throw'", "group_by_overflow_mode = 'any'", 0, 1), "STOP-MEM-GATE"},
	}
	for _, f := range fires {
		_, q, _, err := f18One(t, ctx, conn, run, "SIZE-FIRE-"+f.name+"-"+s.name, f.text, 16)
		if err == nil || !strings.Contains(err.Error(), f.want) || !strings.Contains(err.Error(), "395") || len(q.types) != 1 || q.types[0] != "ExceptionBeforeStart" {
			t.Errorf("SIZE-FIRE-%s %s: err %v, query_log %v, want code 395 %s before start", f.name, s.name, err, q.types, f.want)
		} else {
			t.Logf("SIZE-FIRE-%s %s: code 395 %s, ExceptionBeforeStart, read_rows %d", f.name, s.name, f.want, q.read)
		}
	}
}

// f18Keys = the repo ids of a data map, sorted (text order: only for a fixed run order).
func f18Keys(data map[string]*f18Repo) []string {
	var out []string
	for r := range data {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

// TestFloor13902v18SizeCallS (PLAN-13902-38-16 (ii)): the 12 SIZE-13902-13 calls on CI data (5 repos in 5 depth-1 cells, 3 data parts per
// table, every table of the 3 sets) with the client at max_threads 16. WANT per call: QueryFinish, read_rows <= its read_rows_cap, the
// query ran with max_threads 1 (the SETTINGS clause), peak <= 512 x 100,000 + B, and every out row = the Go cells (rows, bytes, marks,
// repos, max_repo_bytes, heavy_n, flags, cover_rows = org_rows, the coverage_snapshots sums, org_marks_n, kc, budget). Fires at depth 1 of
// each set: cost (>= 0), memory (x 2^30), max_threads 2, no group cap, overflow mode any: code 395 before the scan.
func TestFloor13902v18SizeCallS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	f3Pin(t, "SIZE-13902-13", f18Size, f18SizeSHA256)
	tables := f18Tables()
	conn := f3Schema(t, ctx, tables)
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	repos := []string{"20000000-0000-4000-8800-000000000001", "50000000-0000-4000-9400-000000000002", "90000000-0000-4000-a400-000000000003",
		"d0000000-0000-4000-b400-000000000004", "f8000000-0000-4000-bf00-000000000005"}
	for table := range tables {
		n := 4000
		if table == "test_suite_results" || table == "ci_pipeline_runs" || table == "coverage_snapshots" {
			n = 300000
		}
		f6Scale(t, ctx, conn, table, n, 3, 5300, repos, map[string]string{"run_id": "toString(rand(19) % 200000)"}, "")
	}
	for _, s := range f18Sets {
		data := f18Data(t, ctx, conn, s)
		paths := f18Paths(t, ctx, conn, f18Keys(data), 4)
		for d := 1; d <= 4; d++ {
			phase := fmt.Sprintf("SIZE-%s-D%d", s.name, d)
			text := f18Call(t, s.name, d)
			got, q, mt, err := f18One(t, ctx, conn, run, phase, text, 16)
			if err != nil || len(got) == 0 {
				t.Errorf("%s: rows %d err %v", phase, len(got), err)
				continue
			}
			capRows := f6Uint(t, got[0]["read_rows_cap"])
			t.Logf("F18-SIZE %s: %d cells, read_rows %d (cap %d), peak %d, max_threads %s, %d chars, %d ms, decide %s",
				phase, len(got), q.read, capRows, q.memory, mt, len(text), q.ms, f18Decide(t, got, s, d))
			if len(q.types) != 1 || q.types[0] != "QueryFinish" || q.read > capRows || mt != "1" || q.memory > 512*100000+402653184 {
				t.Errorf("%s: query_log %v read_rows %d (cap %d) max_threads %q peak %d, want QueryFinish, read <= cap, 1, peak <= %d",
					phase, q.types, q.read, capRows, mt, q.memory, 512*100000+402653184)
			}
			if err := f18Compare(t, got, s, d, s.kc, data, paths); err != nil {
				t.Errorf("%s: out != the Go cells: %v", phase, err)
			}
		}
		f18Fires(t, ctx, conn, run, s, f18Call(t, s.name, 1))
	}
}

// f18Probes = the planted repo ids of the cover cell: the zero and the max UUID; each C_h and the UUID one step below / above it in
// each half; the opening constant of fixed depth-2 .. 4 paths and one step around it in each half; 200 pseudo-random v4 UUIDs.
func f18Probes(salt int) []string {
	var out []string
	if salt == 1 {
		out = append(out, "00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff")
		for _, c := range f17RC {
			h := f18Half(c)
			out = append(out, c, f18Plus(h, -1, 0), f18Plus(h, 1, 0), f18Plus(h, 0, -1), f18Plus(h, 0, 1))
		}
		for _, p := range [][]uint64{{0, 7}, {2, 1}, {2, 9}, {15, 15}, {2, 9, 3}, {7, 0, 15}, {2, 9, 3, 12}, {15, 0, 15, 1}, {0, 15, 15, 15}, {9, 8, 8, 8}} {
			h := f18Lower(p)
			out = append(out, h.uuid(), f18Plus(h, -1, 0), f18Plus(h, 1, 0), f18Plus(h, 0, -1), f18Plus(h, 0, 1))
		}
	}
	for i := 0; i < 200; i++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("f18-probe-%d-%d", salt, i)))
		x := []byte(hex.EncodeToString(sum[:16]))
		x[12] = '4'
		x[16] = "89ab"[sum[20]%4]
		out = append(out, string(x[:8])+"-"+string(x[8:12])+"-"+string(x[12:16])+"-"+string(x[16:20])+"-"+string(x[20:]))
	}
	return out
}

// TestFloor13902v18SizeCoverCells (PLAN-13902-38-16 (ii) COVER on cells): the probes of f18Probes in every table of the 3 sets. WANT for
// every set and depth 1..4: the out = the Go cells (each repo in the cell of its Go path, every row counted once: cover_rows = org_rows);
// the Go cell index is non-decreasing over the repos in ClickHouse UUID order (each cell is one key interval); the same after a second
// plant inserted after the first calls (new rows fall in fixed cells).
func TestFloor13902v18SizeCoverCells(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	f3Pin(t, "SIZE-13902-13", f18Size, f18SizeSHA256)
	tables := f18Tables()
	conn := f3Schema(t, ctx, tables)
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	plant := func(salt int, runs string) {
		lit := "['" + strings.Join(f18Probes(salt), "', '") + "']"
		for table := range tables {
			if table == "test_suite_results" || table == "ci_pipeline_runs" || table == "coverage_snapshots" {
				f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO %s (org_id, repo_id, run_id, last_synced) SELECT '%s', toUUID(r), s, toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM (SELECT arrayJoin(%s) AS r) AS a CROSS JOIN (SELECT arrayJoin(%s) AS s) AS b",
					table, fOrg, lit, runs))
				continue
			}
			f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO %s (org_id, repo_id, day, computed_at) SELECT '%s', toUUID(r), toDate('2026-10-01'), toDateTime('2026-10-02 00:00:00', 'UTC') FROM (SELECT arrayJoin(%s) AS r)",
				table, fOrg, lit))
		}
	}
	check := func(phase string) {
		for _, s := range f18Sets {
			data := f18Data(t, ctx, conn, s)
			repos := f18Keys(data)
			paths := f18Paths(t, ctx, conn, repos, 4)
			quoted := "['" + strings.Join(repos, "', '") + "']"
			var order []string
			if err := conn.QueryRow(ctx, "SELECT arraySort(x -> toUUID(x), "+quoted+")").Scan(&order); err != nil {
				t.Fatal(err)
			}
			for d := 1; d <= 4; d++ {
				falls := 0
				for i := 1; i < len(order); i++ {
					if f18Num(paths[order[i]], d) < f18Num(paths[order[i-1]], d) {
						falls++
					}
				}
				got, _, _, err := f18One(t, ctx, conn, run, fmt.Sprintf("COVER-%s-%s-D%d", phase, s.name, d), f18Call(t, s.name, d), 4)
				if err != nil {
					t.Errorf("COVER %s %s D%d: %v", phase, s.name, d, err)
					continue
				}
				if cerr := f18Compare(t, got, s, d, s.kc, data, paths); cerr != nil || falls != 0 {
					t.Errorf("COVER %s %s D%d: out vs Go cells %v; cell index falls %d times in ClickHouse UUID order (want nil, 0)", phase, s.name, d, cerr, falls)
				} else {
					t.Logf("COVER %s %s D%d: %d repos in %d cells = the Go cells, cover_rows = org_rows %s, cells non-decreasing in UUID order", phase, s.name, d, len(repos), len(got), got[0]["org_rows"])
				}
			}
		}
	}
	plant(1, "['1', '22']")
	check("T")
	plant(2, "['3']")
	check("AFTER-T")
}

// f18Fixture = a new scratch database with n rows of each repo in test_suite_results (one data part per repo).
func f18Fixture(t *testing.T, ctx context.Context, rows map[string]int) (driver.Conn, *f6Run) {
	t.Helper()
	conn := f3Schema(t, ctx, f18Tables())
	for i, r := range f18SortedRepos(rows) {
		f6Scale(t, ctx, conn, "test_suite_results", rows[r], 1, 5400+i, []string{r}, map[string]string{"run_id": "toString(rand(19) % 200000)"}, "")
	}
	return conn, &f6Run{t: t, ctx: ctx, conn: conn}
}

func f18SortedRepos(rows map[string]int) []string {
	var out []string
	for r := range rows {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

// f18KcFor = a Kc whose budget is about b bytes (the CI arms force the budget down to the fixture size).
func f18KcFor(b uint64) uint64 { return 67108863900 * 8 / 15 / b }

// TestFloor13902v18SizeSkewDeepenOrgMarks (PLAN-13902-38-15 s2 / s3, -16 (ii)): the hand-off rule (f18Decide) on call-S rows, the budget
// forced to the fixture size by the Kc literal (the only swap). SKEW-80: one repo holds 80 % of the rows and alone is over the budget ->
// STOP (repo over margin) at depth 1. DEEPEN-OK: two heavy repos in one depth-1 cell, in depth-2 cells 1 and 9 -> DEEPEN at 1, OK at 2.
// DEEPEN-STOP: two heavy repos 1 and 2 steps above the cell's constant (one depth-4 cell) -> DEEPEN at 1 .. 3, STOP at 4. ORG marks: no
// coverage_snapshots rows of the org (0 orgs) -> stmt6 STOP-ORG-MARKS; 3 rows of a second org inside another org's granule -> pass
// (the row-level ORG-1 of the floor catches it); 9,000 rows of a second org in their own part -> STOP-ORG-MARKS. Every out = the Go cells.
func TestFloor13902v18SizeSkewDeepenOrgMarks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	f3Pin(t, "SIZE-13902-13", f18Size, f18SizeSHA256)
	s := f18SetByName("run")
	arm := func(name string, rows map[string]int, frac func(data map[string]*f18Repo) uint64, want []string) {
		conn, run := f18Fixture(t, ctx, rows)
		data := f18Data(t, ctx, conn, s)
		paths := f18Paths(t, ctx, conn, f18Keys(data), 4)
		kc := f18KcFor(frac(data))
		for d := 1; d <= len(want); d++ {
			got, _, _, err := f18One(t, ctx, conn, run, fmt.Sprintf("%s-D%d", name, d), f18Kc(t, f18Call(t, s.name, d), s, kc), 4)
			if err != nil {
				t.Errorf("%s D%d: %v", name, d, err)
				continue
			}
			if cerr := f18Compare(t, got, s, d, kc, data, paths); cerr != nil {
				t.Errorf("%s D%d: out vs Go cells: %v", name, d, cerr)
			}
			var cells []string
			for _, r := range got {
				cells = append(cells, fmt.Sprintf("%s:%s/%s/%s/%s", r["cell"], r["bytes"], r["repos"], r["heavy_n"], r["over_budget"]))
			}
			dec := f18Decide(t, got, s, d)
			t.Logf("%s D%d: kc %d budget %d, cells (cell:bytes/repos/heavy/over) %s -> %s", name, d, kc, f18Budget(kc), strings.Join(cells, " "), dec)
			if !strings.HasPrefix(dec, want[d-1]) {
				t.Errorf("%s D%d: decide %q, want %q", name, d, dec, want[d-1])
			}
		}
	}
	lo := func(p ...uint64) f18H { return f18Lower(p) }
	h, l1, l2 := f18Plus(lo(5), 1, 1), f18Plus(lo(9), 1, 1), f18Plus(lo(12), 1, 1)
	arm("SKEW-80", map[string]int{h: 80000, l1: 10000, l2: 10000}, func(data map[string]*f18Repo) uint64 { return data[h].b / 2 }, []string{"STOP repo over margin"})
	a, b, light := f18Plus(lo(2, 1), 1, 1), f18Plus(lo(2, 9), 1, 1), f18Plus(lo(9), 1, 1)
	arm("DEEPEN-OK", map[string]int{a: 60000, b: 60000, light: 3000}, func(data map[string]*f18Repo) uint64 { return max(data[a].b, data[b].b) * 10 / 6 }, []string{"DEEPEN", "OK"})
	a2, b2 := f18Plus(lo(2), 1, 1), f18Plus(lo(2), 2, 2)
	arm("DEEPEN-STOP", map[string]int{a2: 60000, b2: 60000, light: 3000}, func(data map[string]*f18Repo) uint64 { return max(data[a2].b, data[b2].b) * 10 / 6 }, []string{"DEEPEN", "DEEPEN", "DEEPEN", "STOP depth 4 still over"})
	// ORG marks: test_suite_results and ci_pipeline_runs rows of the org, no coverage_snapshots rows
	conn, run := f18Fixture(t, ctx, map[string]int{h: 30000})
	f6Scale(t, ctx, conn, "ci_pipeline_runs", 30000, 1, 5500, []string{h}, map[string]string{"run_id": "toString(rand(19) % 200000)"}, "")
	stop := func(phase, text, want string) {
		_, q, _, err := f18One(t, ctx, conn, run, phase, text, 4)
		if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "395") || len(q.types) != 1 || q.types[0] != "ExceptionBeforeStart" {
			t.Errorf("%s: err %v, query_log %v, want code 395 %s before start", phase, err, q.types, want)
		} else {
			t.Logf("%s: code 395 %s, ExceptionBeforeStart, read_rows %d", phase, want, q.read)
		}
	}
	stop("ORG-MARKS-ZERO-stmt6", f18Call(t, "stmt6", 1), "STOP-ORG-MARKS")
	if _, _, _, err := f18One(t, ctx, conn, run, "ORG-MARKS-ONE-run", f18Call(t, "run", 1), 4); err != nil {
		t.Errorf("ORG-MARKS one org: run call S err %v, want a pass", err)
	}
	second := "f0f0f0f0-0000-0000-0000-000000000000"
	f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, last_synced) SELECT o, toUUID('%s'), toString(number), 's', toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM (SELECT arrayJoin(arrayConcat(arrayWithConstant(100, '%s'), arrayWithConstant(3, '%s'), arrayWithConstant(100, '%s'))) AS o, number FROM numbers(1))",
		h, eOrg, second, fOrg))
	if _, _, _, err := f18One(t, ctx, conn, run, "ORG-MARKS-FEW-run", f18Call(t, "run", 1), 4); err != nil {
		t.Errorf("ORG-MARKS few rows inside another org's granule: call S err %v, want a pass (not seen at mark level)", err)
	} else {
		t.Logf("ORG-MARKS few rows inside another org's granule: call S passes the mark check (the row-level ORG-1 of the floor catches it)")
	}
	f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, last_synced) SELECT '%s', toUUID('%s'), toString(number), 's', toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM numbers(9000)", second, h))
	stop("ORG-MARKS-TWO-run", f18Call(t, "run", 1), "STOP-ORG-MARKS")
}

var f18HashRE = regexp.MustCompile(`(?i)\b(cityHash64|sipHash64|sipHash128|xxHash32|xxHash64|xxh3|farmHash64|farmFingerprint64|metroHash64|murmurHash[23]_[0-9]+|halfMD5|MD5|SHA1|SHA224|SHA256|SHA512|wyHash64|javaHash|hiveHash|intHash32|intHash64)\(`)

// f18HashesWrapped: every hash function call in the code of a statement (comments cut) sits right inside toString( (JSON rounds UInt64);
// at least one hash (replica_tag) is there, so a mutant that drops the toString is seen.
func f18HashesWrapped(text string) error {
	code := chmigrate.StripLineComments(text)
	found := f18HashRE.FindAllStringIndex(code, -1)
	if len(found) == 0 {
		return fmt.Errorf("no hash call found")
	}
	for _, m := range found {
		if !strings.HasSuffix(code[:m[0]], "toString(") {
			return fmt.Errorf("hash %q at %d is not inside toString(", code[m[0]:m[1]], m[0])
		}
	}
	return nil
}

// TestFloor13902v18SizeLenAndOutHashesAreStrings (no ClickHouse; PLAN-13902-38-15 s7): every SIZE-13902-13 call, cut by the card rule, is
// ONE statement of <= 14,000 chars, and every hash in its out is a string; the mutant without the toString fails the hash check.
func TestFloor13902v18SizeLenAndOutHashesAreStrings(t *testing.T) {
	const limit = 14000
	f3Pin(t, "SIZE-13902-13", f18Size, f18SizeSHA256)
	var lens []string
	most := 0
	for i := 1; i <= 12; i++ {
		cut := f10CardCut(t, "SIZE-13902-13", f18Size, fmt.Sprintf("-- stmt%d ", i))
		if len(cut) > limit || !f10OneStatement(cut) {
			t.Errorf("LEN SIZE-13902-13 stmt%d: %d chars, one statement %v (want <= %d, true)", i, len(cut), f10OneStatement(cut), limit)
		}
		most = max(most, len(cut))
		lens = append(lens, fmt.Sprintf("stmt%d %d", i, len(cut)))
		if err := f18HashesWrapped(cut); err != nil {
			t.Errorf("HASH SIZE-13902-13 stmt%d: %v", i, err)
		}
		mut := strings.Replace(cut, "toString(cityHash64(", "(cityHash64(", 1)
		if mut == cut || f18HashesWrapped(mut) == nil {
			t.Errorf("HASH SIZE-13902-13 stmt%d: the mutant without toString passes the check (want a miss)", i)
		}
	}
	t.Logf("LEN SIZE-13902-13 (chars sent, limit %d): %s; max %d. HASH: every hash call inside toString(, the mutant fails", limit, strings.Join(lens, ", "), most)
}

// f18CapGo = the Go derivation of the call-S read_rows_cap of set s on the live system tables (n_rep 1), and the -12 cap (whole-table
// marks of every table of the set) for comparison.
func f18CapGo(t *testing.T, ctx context.Context, conn driver.Conn, s f18Set) (uint64, uint64) {
	t.Helper()
	live := floor2LiveParts(t, ctx, conn)
	var orgMk, rawParts, rawMarks, stoMarks, allMarks, p uint64
	for _, table := range s.raws {
		var n uint64
		if err := conn.QueryRow(ctx, "SELECT count() FROM mergeTreeIndex(currentDatabase(), '"+table+"') WHERE startsWith(org_id, 'f0f0f0f0')").Scan(&n); err != nil {
			t.Fatalf("org marks %s: %v", table, err)
		}
		orgMk += n
		rawParts += live[table].parts
		rawMarks += live[table].marks
	}
	for _, table := range s.stores {
		stoMarks += live[table].marks
	}
	for _, table := range s.tables() {
		allMarks += live[table].marks
		p += live[table].parts
	}
	newCap := (5*(2*8192*(orgMk+rawParts+stoMarks)+p)+3)/4 + 3*(rawMarks+rawParts) + 4*(2*p+1) + 1
	oldCap := (5*(2*allMarks*8192+p)+3)/4 + 2*(rawMarks+rawParts) + 4*(2*p+1) + 1
	return newCap, oldCap
}

// TestFloor13902v18SizeCapOtherOrgLarge (acp read-size-13902-12-acp-1 C1): the cost cap counts the org marks of the raw tables, not the
// whole tables. A second org (e0) holds 8.5 M test_suite_results rows and 4.5 M ci_pipeline_runs / coverage_snapshots rows; the f0 org is
// small (60,000 rows per raw table, 4,000 per stored table). WANT per set at depth 1: the call runs (QueryFinish), its read_rows_cap = the Go
// derivation, cap < 20 M, query_log read_rows <= cap, the out = the Go cells; and the -12 cap (whole-table marks) is >= 20 M for the
// run and stmt6 sets on this data (it would have been a false STOP-COST-GATE).
func TestFloor13902v18SizeCapOtherOrgLarge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	f3Pin(t, "SIZE-13902-13", f18Size, f18SizeSHA256)
	tables := f18Tables()
	conn := f3Schema(t, ctx, tables)
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	repos := []string{"20000000-0000-4000-8800-000000000001", "50000000-0000-4000-9400-000000000002", "90000000-0000-4000-a400-000000000003"}
	runID := "toString(rand(19) % 200000)"
	other := map[string]string{"org_id": "'" + eOrg + "'", "run_id": runID}
	f6Scale(t, ctx, conn, "test_suite_results", 8500000, 5, 5600, repos, other, "")
	f6Scale(t, ctx, conn, "ci_pipeline_runs", 4500000, 3, 5610, repos, other, "")
	f6Scale(t, ctx, conn, "coverage_snapshots", 4500000, 3, 5620, repos, other, "")
	for table := range tables {
		n := 4000
		if table == "test_suite_results" || table == "ci_pipeline_runs" || table == "coverage_snapshots" {
			n = 60000
		}
		f6Scale(t, ctx, conn, table, n, 2, 5630, repos, map[string]string{"run_id": runID}, "")
	}
	for _, s := range f18Sets {
		newCap, oldCap := f18CapGo(t, ctx, conn, s)
		data := f18Data(t, ctx, conn, s)
		paths := f18Paths(t, ctx, conn, f18Keys(data), 1)
		phase := "CAP-OTHER-ORG-" + s.name
		got, q, mt, err := f18One(t, ctx, conn, run, phase, f18Call(t, s.name, 1), 16)
		if err != nil || len(got) == 0 {
			t.Errorf("%s: rows %d err %v (Go cap %d, the -12 cap %d)", phase, len(got), err, newCap, oldCap)
			continue
		}
		capRows := f6Uint(t, got[0]["read_rows_cap"])
		t.Logf("%s: read_rows_cap %d (Go %d), the -12 cap %d, read_rows %d, max_threads %s, %d cells", phase, capRows, newCap, oldCap, q.read, mt, len(got))
		if capRows != newCap || capRows >= 20000000 || q.read > capRows || len(q.types) != 1 || q.types[0] != "QueryFinish" {
			t.Errorf("%s: read_rows_cap %d (Go %d, want equal and < 20,000,000), read_rows %d (want <= cap), query_log %v", phase, capRows, newCap, q.read, q.types)
		}
		if (s.name == "run" || s.name == "stmt6") && oldCap < 20000000 {
			t.Errorf("%s: the -12 cap %d < 20,000,000: the fixture does not show the false STOP (grow the e0 rows)", phase, oldCap)
		}
		if cerr := f18Compare(t, got, s, 1, s.kc, data, paths); cerr != nil {
			t.Errorf("%s: out vs Go cells: %v", phase, cerr)
		}
	}
}
