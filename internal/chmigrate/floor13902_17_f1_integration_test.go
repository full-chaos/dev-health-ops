//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Throwaway exec proof of the FLOOR-13902-17 F1 key ranges (CHAOS-13902, card -39; PLAN-13902-38-10 / -11 / -12): not for merge.
// f17Size = SIZE-13902-10 (call T of each set at depth 3..6, 12 statements) with the org prefix swapped (sha256 pinned). The grid, the
// part atoms and the call-T checks below are the Go copy of l13902-scripts-24/f1-fill.sh (TestFloor13902v17AtomsGolden pins both to
// one text: the same sha256 is in HARNESS-25).
const f17SizeSHA256 = "623afe7b3028eca3643c3a2a5b9c8d6b54b8d7b32cb2e51907fd31cb808acd86"

const f17AtomsGoldenSHA256 = "84c4bb3fb35ad9f968d9d050d65e02d20518d2b98673e5c7639554ed5b73f4e7"

const f17Size = `-- SIZE-13902-10: the F1 call T of CHAOS-13902 (card -39), PLAN-13902-38-10 s3 / -12 (pm (1), (2), acp (2), (3)). ClickHouse, SELECT only,
--   numbers only (grid indices of OUR constants, counts, bytes; no repo id, run id or prefix of one leaves prod; no hash). Lane l13902-38
--   (lead fcsup), 2026-12-03. Prod: NOT EXECUTED.
-- TWELVE statements, one per connector call (cut marker '-- stmtN ' with the space), each <= 14,000 chars: stmt1-3 = depth D 3 for the
--   run parts, the stmt2 set, the stmt6 set, stmt4-6 = D 4, stmt7-9 = D 5, stmt10-12 = D 6 (call T2: a deeper grid of the whole set).
--   pm runs stmt1-3 first, then the deeper calls of a set only when f1-fill.sh names that set (cells over the budget, a part over the
--   margin, or more parts than N_max). All rows of the calls run go into ONE out file (0600, tab-separated, one header line, '# rows=<N>'
--   last), read by l13902-scripts-24/f1-fill.sh.
-- No call is split by repo cell group (acp (2)): each call's own cost gate STOPs when its read is over the pass path.

-- stmt1 SIZE-13902-10 call T, set run (the run parts of FLOOR-13902-17), depth D 3: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 3 (0 = run_id < '000',
--   1..1000 = the 3-digit prefix + 1, 1001 = first byte above '9'); cell = I x 1002 + J. ONE grouped scan per table of the set
--   (test_suite_results, testops_test_metrics_daily), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 22) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 20, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of test_suite_results, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 1002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('test_suite_results')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('test_suite_results')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(16032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 22) * 128, 375) AS budget
SELECT 'run' AS set_name, toUInt64(3) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 22)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 22)) AS u_over, count() OVER () AS n_parts, toUInt64(20) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 1002) + 1, intDiv(t.last_cell, 1002) - intDiv(t.first_cell, 1002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 1001, f1k > 3, toUInt64(substring(run_id, 1, 3)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(3 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 3) + 1)), [toUInt8(0)])) AS f1k FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt2 SIZE-13902-10 call T, set stmt2 (stmt2 set of FLOOR-13902-17), depth D 3: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 3 (0 = run_id < '000',
--   1..1000 = the 3-digit prefix + 1, 1001 = first byte above '9'); cell = I x 1002 + J. ONE grouped scan per table of the set
--   (ci_pipeline_runs, cicd_metrics_daily, testops_pipeline_metrics_daily, testops_pipeline_stability, testops_quality_drag, testops_release_confidence), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 18) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 10, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of ci_pipeline_runs, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 1002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('ci_pipeline_runs')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(16032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 18) * 128, 375) AS budget
SELECT 'stmt2' AS set_name, toUInt64(3) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 18)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 18)) AS u_over, count() OVER () AS n_parts, toUInt64(10) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 1002) + 1, intDiv(t.last_cell, 1002) - intDiv(t.first_cell, 1002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 1001, f1k > 3, toUInt64(substring(run_id, 1, 3)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(3 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 3) + 1)), [toUInt8(0)])) AS f1k FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt3 SIZE-13902-10 call T, set stmt6 (stmt6 set of FLOOR-13902-17), depth D 3: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 3 (0 = run_id < '000',
--   1..1000 = the 3-digit prefix + 1, 1001 = first byte above '9'); cell = I x 1002 + J. ONE grouped scan per table of the set
--   (ci_pipeline_runs, coverage_snapshots, testops_coverage_metrics_daily), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 15) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 7, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of ci_pipeline_runs and coverage_snapshots, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 1002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('ci_pipeline_runs', 'coverage_snapshots')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(16032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 15) * 128, 375) AS budget
SELECT 'stmt6' AS set_name, toUInt64(3) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 15)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 15)) AS u_over, count() OVER () AS n_parts, toUInt64(7) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 1002) + 1, intDiv(t.last_cell, 1002) - intDiv(t.first_cell, 1002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 1001, f1k > 3, toUInt64(substring(run_id, 1, 3)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(3 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 3) + 1)), [toUInt8(0)])) AS f1k FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 1001, f1k > 3, toUInt64(substring(run_id, 1, 3)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(3 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 3) + 1)), [toUInt8(0)])) AS f1k FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt4 SIZE-13902-10 call T, set run (the run parts of FLOOR-13902-17), depth D 4: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 4 (0 = run_id < '0000',
--   1..10000 = the 4-digit prefix + 1, 10001 = first byte above '9'); cell = I x 10002 + J. ONE grouped scan per table of the set
--   (test_suite_results, testops_test_metrics_daily), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 22) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 20, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of test_suite_results, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 10002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('test_suite_results')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('test_suite_results')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(160032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 22) * 128, 375) AS budget
SELECT 'run' AS set_name, toUInt64(4) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 22)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 22)) AS u_over, count() OVER () AS n_parts, toUInt64(20) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 10002) + 1, intDiv(t.last_cell, 10002) - intDiv(t.first_cell, 10002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 10001, f1k > 4, toUInt64(substring(run_id, 1, 4)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(4 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 4) + 1)), [toUInt8(0)])) AS f1k FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt5 SIZE-13902-10 call T, set stmt2 (stmt2 set of FLOOR-13902-17), depth D 4: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 4 (0 = run_id < '0000',
--   1..10000 = the 4-digit prefix + 1, 10001 = first byte above '9'); cell = I x 10002 + J. ONE grouped scan per table of the set
--   (ci_pipeline_runs, cicd_metrics_daily, testops_pipeline_metrics_daily, testops_pipeline_stability, testops_quality_drag, testops_release_confidence), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 18) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 10, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of ci_pipeline_runs, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 10002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('ci_pipeline_runs')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(160032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 18) * 128, 375) AS budget
SELECT 'stmt2' AS set_name, toUInt64(4) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 18)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 18)) AS u_over, count() OVER () AS n_parts, toUInt64(10) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 10002) + 1, intDiv(t.last_cell, 10002) - intDiv(t.first_cell, 10002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 10001, f1k > 4, toUInt64(substring(run_id, 1, 4)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(4 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 4) + 1)), [toUInt8(0)])) AS f1k FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt6 SIZE-13902-10 call T, set stmt6 (stmt6 set of FLOOR-13902-17), depth D 4: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 4 (0 = run_id < '0000',
--   1..10000 = the 4-digit prefix + 1, 10001 = first byte above '9'); cell = I x 10002 + J. ONE grouped scan per table of the set
--   (ci_pipeline_runs, coverage_snapshots, testops_coverage_metrics_daily), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 15) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 7, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of ci_pipeline_runs and coverage_snapshots, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 10002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('ci_pipeline_runs', 'coverage_snapshots')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(160032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 15) * 128, 375) AS budget
SELECT 'stmt6' AS set_name, toUInt64(4) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 15)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 15)) AS u_over, count() OVER () AS n_parts, toUInt64(7) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 10002) + 1, intDiv(t.last_cell, 10002) - intDiv(t.first_cell, 10002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 10001, f1k > 4, toUInt64(substring(run_id, 1, 4)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(4 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 4) + 1)), [toUInt8(0)])) AS f1k FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 10001, f1k > 4, toUInt64(substring(run_id, 1, 4)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(4 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 4) + 1)), [toUInt8(0)])) AS f1k FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 10002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt7 SIZE-13902-10 call T, set run (the run parts of FLOOR-13902-17), depth D 5: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 5 (0 = run_id < '00000',
--   1..100000 = the 5-digit prefix + 1, 100001 = first byte above '9'); cell = I x 100002 + J. ONE grouped scan per table of the set
--   (test_suite_results, testops_test_metrics_daily), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 22) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 20, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of test_suite_results, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 100002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('test_suite_results')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('test_suite_results')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(1600032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 22) * 128, 375) AS budget
SELECT 'run' AS set_name, toUInt64(5) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 22)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 22)) AS u_over, count() OVER () AS n_parts, toUInt64(20) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 100002) + 1, intDiv(t.last_cell, 100002) - intDiv(t.first_cell, 100002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 100001, f1k > 5, toUInt64(substring(run_id, 1, 5)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(5 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 5) + 1)), [toUInt8(0)])) AS f1k FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt8 SIZE-13902-10 call T, set stmt2 (stmt2 set of FLOOR-13902-17), depth D 5: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 5 (0 = run_id < '00000',
--   1..100000 = the 5-digit prefix + 1, 100001 = first byte above '9'); cell = I x 100002 + J. ONE grouped scan per table of the set
--   (ci_pipeline_runs, cicd_metrics_daily, testops_pipeline_metrics_daily, testops_pipeline_stability, testops_quality_drag, testops_release_confidence), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 18) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 10, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of ci_pipeline_runs, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 100002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('ci_pipeline_runs')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(1600032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 18) * 128, 375) AS budget
SELECT 'stmt2' AS set_name, toUInt64(5) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 18)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 18)) AS u_over, count() OVER () AS n_parts, toUInt64(10) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 100002) + 1, intDiv(t.last_cell, 100002) - intDiv(t.first_cell, 100002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 100001, f1k > 5, toUInt64(substring(run_id, 1, 5)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(5 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 5) + 1)), [toUInt8(0)])) AS f1k FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt9 SIZE-13902-10 call T, set stmt6 (stmt6 set of FLOOR-13902-17), depth D 5: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 5 (0 = run_id < '00000',
--   1..100000 = the 5-digit prefix + 1, 100001 = first byte above '9'); cell = I x 100002 + J. ONE grouped scan per table of the set
--   (ci_pipeline_runs, coverage_snapshots, testops_coverage_metrics_daily), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 15) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 7, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of ci_pipeline_runs and coverage_snapshots, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 100002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('ci_pipeline_runs', 'coverage_snapshots')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(1600032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 15) * 128, 375) AS budget
SELECT 'stmt6' AS set_name, toUInt64(5) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 15)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 15)) AS u_over, count() OVER () AS n_parts, toUInt64(7) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 100002) + 1, intDiv(t.last_cell, 100002) - intDiv(t.first_cell, 100002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 100001, f1k > 5, toUInt64(substring(run_id, 1, 5)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(5 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 5) + 1)), [toUInt8(0)])) AS f1k FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 100001, f1k > 5, toUInt64(substring(run_id, 1, 5)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(5 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 5) + 1)), [toUInt8(0)])) AS f1k FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 100002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt10 SIZE-13902-10 call T, set run (the run parts of FLOOR-13902-17), depth D 6: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 6 (0 = run_id < '000000',
--   1..1000000 = the 6-digit prefix + 1, 1000001 = first byte above '9'); cell = I x 1000002 + J. ONE grouped scan per table of the set
--   (test_suite_results, testops_test_metrics_daily), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 22) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 20, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of test_suite_results, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 1000002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('test_suite_results')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('test_suite_results')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(16000032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 22) * 128, 375) AS budget
SELECT 'run' AS set_name, toUInt64(6) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 22)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 22)) AS u_over, count() OVER () AS n_parts, toUInt64(20) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 1000002) + 1, intDiv(t.last_cell, 1000002) - intDiv(t.first_cell, 1000002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 1000001, f1k > 6, toUInt64(substring(run_id, 1, 6)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(6 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 6) + 1)), [toUInt8(0)])) AS f1k FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt11 SIZE-13902-10 call T, set stmt2 (stmt2 set of FLOOR-13902-17), depth D 6: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 6 (0 = run_id < '000000',
--   1..1000000 = the 6-digit prefix + 1, 1000001 = first byte above '9'); cell = I x 1000002 + J. ONE grouped scan per table of the set
--   (ci_pipeline_runs, cicd_metrics_daily, testops_pipeline_metrics_daily, testops_pipeline_stability, testops_quality_drag, testops_release_confidence), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 18) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 10, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of ci_pipeline_runs, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 1000002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('ci_pipeline_runs')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(16000032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 18) * 128, 375) AS budget
SELECT 'stmt2' AS set_name, toUInt64(6) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 18)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 18)) AS u_over, count() OVER () AS n_parts, toUInt64(10) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 1000002) + 1, intDiv(t.last_cell, 1000002) - intDiv(t.first_cell, 1000002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 1000001, f1k > 6, toUInt64(substring(run_id, 1, 6)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(6 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 6) + 1)), [toUInt8(0)])) AS f1k FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_pipeline_stability WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_quality_drag WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_release_confidence WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;

-- stmt12 SIZE-13902-10 call T, set stmt6 (stmt6 set of FLOOR-13902-17), depth D 6: numbers only, one statement, no SET.
--   Grid (FLOOR-13902-17 header): repo cell I = the count of C_h <= repo_id (rc, h = 1..15), run cell J at depth 6 (0 = run_id < '000000',
--   1..1000000 = the 6-digit prefix + 1, 1000001 = first byte above '9'); cell = I x 1000002 + J. ONE grouped scan per table of the set
--   (ci_pipeline_runs, coverage_snapshots, testops_coverage_metrics_daily), every version, no FINAL (pm (1): all versions of a key are in one cell; a stored row
--   goes to (I, 0)), and ONE scan per table by repo cell (org rows; repos per repo cell of the raw tables, for the edge).
--   Tiling in cell order: part = the cells whose bytes BEFORE them, intDiv'd by the budget, are equal; budget = intDiv(u_limit(K 15) x 128,
--   375) = u_limit x 0.8 / 1.5 / 1.25 / 1.25, and a cell above budget / 4 counts in cells_over (f1-fill STOP), so a part <= 1.25 x budget.
--   edge = 3 x 8192 x the active parts of the raw tables x the repos of the repo cells the part spans x the part's bytes per row (the
--   FLOOR-13902-17 u_part edge, here an upper bound). Out: one row per part p: start_cell (a grid index of OUR constants; the fill sets part 0 to 0),
--   rows, bytes, edge, max_cell (the largest cell), cells_over, cells, margin_ok = (bytes + edge) x 1.5 <= 0.8 x u_limit, u_over = bytes +
--   edge > u_limit; n_parts, n_max 7, cover_rows (sum of the parts' rows) = org_rows (the repo-cell scan), budget, read_rows_cap,
--   read_at. f1-fill.sh takes the smallest D whose rows pass every check (exit 3 when none does).
-- Cost gate: read_rows_cap = n_rep x (ceil(1.25 x (2 x sum(marks) x 8192 + P)) (the two scans of each table) + the mergeTreeIndex rows
--   (marks + 1 per active part of each raw table) + 4 x (2P + 1) + 1), P = the active parts of the set's tables.
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the index marks of ci_pipeline_runs and coverage_snapshots, else STOP-ORG-MARKS.
-- Memory gate: 160 x min(16 x 1000002, the set's rows) (the cell groups) + B < 1 GiB, max_threads <= 16, else STOP-MEM-GATE.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  [toUUID('10000000-0000-0000-8400-000000000000'), toUUID('20000000-0000-0000-8800-000000000000'), toUUID('30000000-0000-0000-8c00-000000000000'), toUUID('40000000-0000-0000-9000-000000000000'), toUUID('50000000-0000-0000-9400-000000000000'), toUUID('60000000-0000-0000-9800-000000000000'), toUUID('70000000-0000-0000-9c00-000000000000'), toUUID('80000000-0000-0000-a000-000000000000'), toUUID('90000000-0000-0000-a400-000000000000'), toUUID('a0000000-0000-0000-a800-000000000000'), toUUID('b0000000-0000-0000-ac00-000000000000'), toUUID('c0000000-0000-0000-b000-000000000000'), toUUID('d0000000-0000-0000-b400-000000000000'), toUUID('e0000000-0000-0000-b800-000000000000'), toUUID('f0000000-0000-0000-bc00-000000000000')] AS rc,
  (SELECT (n_rep * (intDiv(5 * (2 * sum(marks) * 8192 + count()) + 3, 4) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 4 * (2 * count() + 1) + 1), sum(rows), countIf(table IN ('ci_pipeline_runs', 'coverage_snapshots')))
     FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS pm,
  tupleElement(pm, 1) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT throwIf(org_gate = 0 AND (160 * least(16000032, tupleElement(pm, 2)) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((rcell, nr, n)) FROM (
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, uniqExact(repo_id) AS nr, count() AS n
       FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell
     UNION ALL
     SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) AS rcell, toUInt64(0) AS nr, count() AS n
       FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY rcell)) AS rg,
  arrayMap(i -> arraySum(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = i, rg))), range(16)) AS rrep,
  arraySum(arrayMap(x -> tupleElement(x, 3), rg)) AS org_rows,
  intDiv(intDiv(671088639, 15) * 128, 375) AS budget
SELECT 'stmt6' AS set_name, toUInt64(6) AS d, q.part AS part, q.start_cell AS start_cell, q.rows AS rows, q.bytes AS bytes, q.edge AS edge,
  q.max_cell AS max_cell, q.cells_over AS cells_over, q.cells AS cells, toUInt8((q.bytes + q.edge) * 15 <= 8 * intDiv(671088639, 15)) AS margin_ok,
  toUInt8(q.bytes + q.edge > intDiv(671088639, 15)) AS u_over, count() OVER () AS n_parts, toUInt64(7) AS n_max,
  sum(q.rows) OVER () AS cover_rows, org_rows, budget, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt64(row_number() OVER (ORDER BY t.first_cell) - 1) AS part, t.first_cell AS start_cell,
    t.rows AS rows, t.bytes AS bytes, t.max_cell AS max_cell, t.cells_over AS cells_over, t.cells AS cells,
    24576 * tupleElement(pm, 3) * arraySum(arraySlice(rrep, intDiv(t.first_cell, 1000002) + 1, intDiv(t.last_cell, 1000002) - intDiv(t.first_cell, 1000002) + 1))
      * intDiv(t.bytes + t.rows, greatest(t.rows, 1)) AS edge
  FROM (
    SELECT min(w.cell) AS first_cell, max(w.cell) AS last_cell, sum(w.rows) AS rows, sum(w.bytes) AS bytes, max(w.bytes) AS max_cell,
      countIf(w.bytes * 4 > budget) AS cells_over, count() AS cells
    FROM (
      SELECT g.cell AS cell, g.rows AS rows, g.bytes AS bytes,
        intDiv(sum(g.bytes) OVER (ORDER BY g.cell ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), budget) AS pid
      FROM (SELECT cell, sum(r) AS rows, sum(b) AS bytes FROM (
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 1000001, f1k > 6, toUInt64(substring(run_id, 1, 6)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(6 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 6) + 1)), [toUInt8(0)])) AS f1k FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 + multiIf(substring(run_id, 1, 1) < '0', 0, substring(run_id, 1, 1) > '9', 1000001, f1k > 6, toUInt64(substring(run_id, 1, 6)) + 1,
        (toUInt64OrZero(substring(run_id, 1, f1k - 1)) + if(substring(run_id, f1k, 1) > '9', 1, 0)) * intExp10(6 + 1 - f1k)) AS cell,
      count() AS r, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS b
    FROM (SELECT *, arrayFirstIndex(x -> x < 48 OR x > 57, arrayConcat(arrayMap(i -> reinterpretAsUInt8(substring(run_id, i, 1)), range(1, least(length(run_id), 6) + 1)), [toUInt8(0)])) AS f1k FROM coverage_snapshots WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0) GROUP BY cell
    UNION ALL
    SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * 1000002 AS cell, count() AS r, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS b
    FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND mem_gate = 0 GROUP BY cell
      ) GROUP BY cell) AS g
    ) AS w
    GROUP BY w.pid
  ) AS t
) AS q
WHERE cost_gate = 0 AND org_gate = 0 AND mem_gate = 0
ORDER BY part;
`

// f17RC = the repo cuts C_1..C_15 of the F1 grid (FLOOR-13902-17 header): both UUID halves rise with h.
var f17RC = [15]string{"10000000-0000-0000-8400-000000000000", "20000000-0000-0000-8800-000000000000", "30000000-0000-0000-8c00-000000000000", "40000000-0000-0000-9000-000000000000", "50000000-0000-0000-9400-000000000000", "60000000-0000-0000-9800-000000000000", "70000000-0000-0000-9c00-000000000000", "80000000-0000-0000-a000-000000000000", "90000000-0000-0000-a400-000000000000", "a0000000-0000-0000-a800-000000000000", "b0000000-0000-0000-ac00-000000000000", "c0000000-0000-0000-b000-000000000000", "d0000000-0000-0000-b400-000000000000", "e0000000-0000-0000-b800-000000000000", "f0000000-0000-0000-bc00-000000000000"}

type f17Set struct {
	name         string
	labels       []string // part p -> the FLOOR-13902-17 statement
	raws, stores []string // the tables of the set in call T (raw: repo + run cell; stored: repo cell, run cell 0)
	nmax         int
	k            uint64
}

var f17Sets = []f17Set{
	{"run", []string{"stmt5", "stmt8", "stmt9", "stmt10", "stmt11", "stmt12", "stmt13", "stmt14", "stmt15", "stmt16",
		"stmt36", "stmt37", "stmt38", "stmt39", "stmt40", "stmt41", "stmt42", "stmt43", "stmt44", "stmt45"},
		[]string{"test_suite_results"}, []string{"testops_test_metrics_daily"}, 20, 22},
	{"stmt2", []string{"stmt2", "stmt23", "stmt24", "stmt25", "stmt26", "stmt27", "stmt31", "stmt32", "stmt46", "stmt47"},
		[]string{"ci_pipeline_runs"}, []string{"cicd_metrics_daily", "testops_pipeline_metrics_daily", "testops_pipeline_stability", "testops_quality_drag", "testops_release_confidence"}, 10, 18},
	{"stmt6", []string{"stmt6", "stmt28", "stmt29", "stmt30", "stmt33", "stmt34", "stmt35"},
		[]string{"ci_pipeline_runs", "coverage_snapshots"}, []string{"testops_coverage_metrics_daily"}, 7, 15},
}

// f17SetOf: the set index and part number of an F1 part statement.
func f17SetOf(label string) (int, int, bool) {
	for i, s := range f17Sets {
		for p, l := range s.labels {
			if l == label {
				return i, p, true
			}
		}
	}
	return 0, 0, false
}

func f17SetByName(name string) f17Set {
	for _, s := range f17Sets {
		if s.name == name {
			return s
		}
	}
	panic("no F1 set " + name)
}

// f17M = the run cells per repo cell at depth d (10^d prefixes + cell 0 + cell ':').
func f17M(d int) uint64 {
	m := uint64(1)
	for i := 0; i < d; i++ {
		m *= 10
	}
	return m + 2
}

// f17S = the lower bound S_j of run cell j (1..10^d: j - 1 as d digits; 10^d + 1: ':').
func f17S(j uint64, d int) string {
	if j == f17M(d)-1 {
		return ":"
	}
	return fmt.Sprintf("%0*d", d, j-1)
}

func f17U(h uint64) string { return "toUUID('" + f17RC[h-1] + "')" }

// f17RawLower = (I, J) >= cell c on (repo_id, run_id); "" when always true (c = 0).
func f17RawLower(c uint64, d int) string {
	m := f17M(d)
	i, j := c/m, c%m
	switch {
	case c == 0:
		return ""
	case j == 0:
		return "repo_id >= " + f17U(i)
	case i == 0:
		return "(repo_id >= " + f17U(1) + " OR run_id >= '" + f17S(j, d) + "')"
	case i == 15:
		return "(repo_id >= " + f17U(15) + " AND run_id >= '" + f17S(j, d) + "')"
	}
	return "(repo_id >= " + f17U(i+1) + " OR (repo_id >= " + f17U(i) + " AND run_id >= '" + f17S(j, d) + "'))"
}

// f17RawUpper = (I, J) < cell c (c > 0).
func f17RawUpper(c uint64, d int) string {
	m := f17M(d)
	i, j := c/m, c%m
	switch {
	case j == 0:
		return "repo_id < " + f17U(i)
	case i == 0:
		return "(repo_id < " + f17U(1) + " AND run_id < '" + f17S(j, d) + "')"
	case i == 15:
		return "(repo_id < " + f17U(15) + " OR run_id < '" + f17S(j, d) + "')"
	}
	return "(repo_id < " + f17U(i+1) + " AND (repo_id < " + f17U(i) + " OR run_id < '" + f17S(j, d) + "'))"
}

// f17StoLower / f17StoUpper: a stored row of repo cell I sits in cell (I, 0); "" = always true, "0" = never.
func f17StoLower(c uint64, d int) string {
	m := f17M(d)
	i, j := c/m, c%m
	switch {
	case c == 0:
		return ""
	case j == 0:
		return "repo_id >= " + f17U(i)
	case i == 15:
		return "0"
	}
	return "repo_id >= " + f17U(i+1)
}

func f17StoUpper(c uint64, d int) string {
	m := f17M(d)
	i, j := c/m, c%m
	switch {
	case j == 0:
		return "repo_id < " + f17U(i)
	case i == 15:
		return ""
	}
	return "repo_id < " + f17U(i+1)
}

// f17PartAtoms = the raw and stored atoms of part p of a tiling (starts, depth d); a part p >= len(starts) = "0" (an empty tail part).
func f17PartAtoms(starts []uint64, p, d int) (string, string) {
	if p >= len(starts) {
		return "0", "0"
	}
	var r, s []string
	if a := f17RawLower(starts[p], d); a != "" {
		r = append(r, a)
	}
	if a := f17StoLower(starts[p], d); a != "" {
		s = append(s, a)
	}
	if p+1 < len(starts) {
		r = append(r, f17RawUpper(starts[p+1], d))
		if a := f17StoUpper(starts[p+1], d); a != "" {
			s = append(s, a)
		}
	}
	raw, sto := "1", "1"
	if len(r) > 0 {
		raw = "(" + strings.Join(r, " AND ") + ")"
	}
	for _, a := range s {
		if a == "0" {
			return raw, "0"
		}
	}
	if len(s) > 0 {
		sto = "(" + strings.Join(s, " AND ") + ")"
	}
	return raw, sto
}

// f17Tiling = the part starts (cell indices, part 0 at 0) of each set at depth d.
type f17Tiling struct {
	d      int
	starts map[string][]uint64
}

// f17FillOne fills the F1 placeholders of one statement (drop: the part's atoms -> '0', the DROP-PART mutant); other labels unchanged.
func f17FillOne(text, label string, tl f17Tiling, drop bool) string {
	si, p, ok := f17SetOf(label)
	if !ok {
		return text
	}
	n := strings.TrimPrefix(label, "stmt")
	raw, sto := "0", "0"
	if !drop {
		raw, sto = f17PartAtoms(tl.starts[f17Sets[si].name], p, tl.d)
	}
	return strings.NewReplacer("{{F1_RAW_S"+n+"}}", raw, "{{F1_STO_S"+n+"}}", sto).Replace(text)
}

func f17FillAll(forms map[string]string, tl f17Tiling) map[string]string {
	out := map[string]string{}
	for label, text := range forms {
		out[label] = f17FillOne(text, label, tl, false)
	}
	return out
}

// f17Worst = every F1 placeholder of text filled with the longest atoms (depth 6, part 1 of 3 inside repo cells 2 .. 5): the LEN cells.
func f17Worst(text string) string {
	m := f17M(6)
	raw, sto := f17PartAtoms([]uint64{0, 2*m + 123457, 5*m + 654322}, 1, 6)
	text = regexp.MustCompile("\\{\\{F1_RAW_S[0-9]+\\}\\}").ReplaceAllLiteralString(text, raw)
	return regexp.MustCompile("\\{\\{F1_STO_S[0-9]+\\}\\}").ReplaceAllLiteralString(text, sto)
}

// f17Atoms reads the filled atoms back from a statement text (its u_part scans): the Go gate derivation of U uses them.
func f17Atoms(t *testing.T, text string, sp f6Spec) (string, string) {
	t.Helper()
	org := "WHERE startsWith\\(org_id, '[0-9a-f]{8}'\\) AND "
	m := regexp.MustCompile("FROM " + sp.raws[0] + "\n     " + org + "(.*) AND org_gate = 0\\)").FindStringSubmatch(text)
	if m == nil {
		t.Fatalf("stmt%d: no filled raw atom in the u_part scan of %s", sp.stmt, sp.raws[0])
	}
	if len(sp.stores) == 0 {
		return m[1], ""
	}
	s := regexp.MustCompile("FROM " + sp.stores[0] + "\n     " + org + "day >= toDate\\('[^']*'\\) AND day <= toDate\\('[^']*'\\) AND (.*) AND org_gate = 0\\)").FindStringSubmatch(text)
	if s == nil {
		t.Fatalf("stmt%d: no filled stored atom in the u_part scan of %s", sp.stmt, sp.stores[0])
	}
	return m[1], s[1]
}

// f17Gate = the WITH of an F1 part (FLOOR-13902-17): the -15 gate + the mark ORG-1 (org_gate), the F1 atoms and the edge of each FINAL
// table in u_part, the mergeTreeIndex rows in the cost cap (the lane generator, written again in Go).
func (sp f6Spec) f17Gate() string {
	names := sp.names()
	var arms, marks, scans []string
	for _, t := range names {
		if sp.k[t] > 1 {
			arms = append(arms, fmt.Sprintf("table = '%s', %d", t, sp.k[t]))
		}
	}
	for _, t := range sp.raws {
		marks = append(marks, "(SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), '"+t+"') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1")
	}
	in := func(xs []string, x string) bool {
		for _, y := range xs {
			if y == x {
				return true
			}
		}
		return false
	}
	n := fmt.Sprint(sp.stmt)
	for _, t := range names {
		cols := strings.Join(f6Pairs[t], ", ")
		if in(sp.raws, t) {
			scans = append(scans, "(SELECT sum(byteSize("+cols+")) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = '"+t+"') * uniqExact(repo_id) * intDiv(sum(byteSize("+cols+")) + count(), greatest(count(), 1)) FROM "+t+
				"\n     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S"+n+"}} AND org_gate = 0)")
		} else if in(sp.stores, t) {
			scans = append(scans, "(SELECT sum(byteSize("+cols+")) FROM "+t+
				"\n     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S"+n+"}} AND org_gate = 0)")
		}
	}
	weight := ""
	if len(arms) > 0 {
		weight = " * multiIf(" + strings.Join(arms, ", ") + ", 1)"
	}
	memIn, pcTerm, uOpen, uClose, uExpr := "", "", "  (", ")", "u_part"
	if len(sp.whole) > 0 {
		memIn = "  (SELECT (" + sp.wholeSum() + ", count())\n     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('" + strings.Join(sp.whole, "', '") + "')) AS mem_in,\n"
		pcTerm = " + 2 * tupleElement(mem_in, 2)"
		uExpr = "(tupleElement(mem_in, 1) + u_part)"
	}
	if len(scans) == 1 {
		uOpen, uClose = "  ", ""
	}
	return "WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,\n" + memIn +
		fmt.Sprintf("  (SELECT n_rep * (%d * intDiv(5 * (sum(marks%s) * 8192 + count()) + 3, 4) + %d * (2 * count() + 1) + sumIf(marks + 1, table IN ('%s'))%s + 1) FROM system.parts WHERE active AND database = currentDatabase()\n",
			sp.f, weight, 1+sp.s, strings.Join(sp.raws, "', '"), pcTerm) +
		"      AND table IN ('" + strings.Join(names, "', '") + "')) AS read_rows_cap,\n" +
		"  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,\n" +
		"  (SELECT throwIf(" + strings.Join(marks, " OR ") + ", 'STOP-ORG-MARKS')) AS org_gate,\n" +
		uOpen + strings.Join(scans, "\n   + ") + uClose + " AS u_part,\n" +
		fmt.Sprintf("  (SELECT throwIf(cost_gate = 0 AND (%d * %s + %d >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate", sp.K, uExpr, sp.B)
}

// f17Meta = the Go derivation of an F1 part's read_rows_cap (n_rep 1) and U on the live system tables, with the atoms of its text.
func (sp f6Spec) f17Meta(t *testing.T, ctx context.Context, conn driver.Conn) f6Meta {
	t.Helper()
	live := floor2LiveParts(t, ctx, conn)
	var w, p, mk, u, pc, scan uint64
	for _, table := range sp.tables {
		k := sp.k[table]
		if k == 0 {
			k = 1
		}
		w += k * live[table].marks
		p += live[table].parts
	}
	for _, table := range sp.raws {
		mk += live[table].marks + live[table].parts
	}
	if len(sp.whole) > 0 {
		q := "SELECT " + sp.wholeSum() + ", count() FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('" + strings.Join(sp.whole, "', '") + "')"
		if err := conn.QueryRow(ctx, q).Scan(&u, &pc); err != nil {
			t.Fatalf("mem_in whole: %v", err)
		}
	}
	for _, table := range sp.raws {
		var b, n, repos uint64
		q := "SELECT sum(byteSize(" + strings.Join(f6Pairs[table], ", ") + ")), count(), uniqExact(repo_id) FROM " + table + " WHERE startsWith(org_id, 'f0f0f0f0') AND " + sp.rawAtom
		if err := conn.QueryRow(ctx, q).Scan(&b, &n, &repos); err != nil {
			t.Fatalf("u_part %s: %v", table, err)
		}
		den := n
		if den == 0 {
			den = 1
		}
		u += b + 24576*live[table].parts*repos*((b+n)/den)
		scan += live[table].rows
	}
	for _, table := range sp.stores {
		var b uint64
		q := "SELECT sum(byteSize(" + strings.Join(f6Pairs[table], ", ") + ")) FROM " + table + " WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('" + sp.from + "') AND day <= toDate('" + sp.to + "') AND " + sp.stoAtom
		if err := conn.QueryRow(ctx, q).Scan(&b); err != nil {
			t.Fatalf("u_part %s: %v", table, err)
		}
		u += b
		scan += live[table].rows
	}
	return f6Meta{sp.f*((5*(w*8192+p)+3)/4) + (1+sp.s)*(2*p+1) + mk + 2*pc + 1, p, pc, u, scan + mk, u}
}

// f17CallT = the SIZE-13902-10 call of a set at depth d (one statement, no ';').
func f17CallT(t *testing.T, set string, d int) string {
	t.Helper()
	idx := map[string]int{"run": 1, "stmt2": 2, "stmt6": 3}[set] + 3*(d-3)
	for _, st := range floor2Split(f17Size) {
		if st.label == fmt.Sprintf("stmt%d", idx) {
			return st.text
		}
	}
	t.Fatalf("SIZE-13902-10: no stmt%d", idx)
	return ""
}

// f17Budget = the call text with the budget forced (budget 1 = one part per non-empty cell: the cell list).
func f17Budget(t *testing.T, text string, k, budget uint64) string {
	return f6ReplaceNth(t, text, fmt.Sprintf("intDiv(intDiv(671088639, %d) * 128, 375) AS budget", k), fmt.Sprintf("toUInt64(%d) AS budget", budget), 0, 1)
}

type f17Cell struct{ cell, rows, bytes uint64 }

// f17Cells = the non-empty cells of a set at depth d in cell order (call T with budget 1).
func f17Cells(t *testing.T, run *f6Run, s f17Set, d int) []f17Cell {
	t.Helper()
	rows, err := run.query(fmt.Sprintf("CELLS-%s-D%d", s.name, d), "callT", f17Budget(t, f17CallT(t, s.name, d), s.k, 1), 4, nil)
	if err != nil {
		t.Fatalf("call T cells %s D%d: %v", s.name, d, err)
	}
	var out []f17Cell
	for _, r := range rows {
		out = append(out, f17Cell{f6Uint(t, r["start_cell"]), f6Uint(t, r["rows"]), f6Uint(t, r["bytes"])})
	}
	return out
}

// f17Group = the starts of at most n parts of about equal bytes over the cells (the first cell whose bytes before it pass k / n).
func f17Group(cells []f17Cell, n int) []uint64 {
	var total, cum uint64
	for _, c := range cells {
		total += c.bytes
	}
	starts := []uint64{0}
	for i, c := range cells {
		if i > 0 && len(starts) < n && cum*uint64(n) >= total*uint64(len(starts)) {
			starts = append(starts, c.cell)
		}
		cum += c.bytes
	}
	return starts
}

// f17Tile = a tiling of the sets named in n at depth d from the data now: n[set] parts of about equal bytes (CI only; prod takes call T).
func f17Tile(t *testing.T, run *f6Run, d int, n map[string]int) f17Tiling {
	t.Helper()
	tl := f17Tiling{d: d, starts: map[string][]uint64{}}
	for _, s := range f17Sets {
		if n[s.name] == 0 {
			continue // a set the caller does not tile: its parts get the '0' atoms (empty)
		}
		cells := f17Cells(t, run, s, d)
		tl.starts[s.name] = f17Group(cells, n[s.name])
		t.Logf("TILING %s D%d: %d non-empty cells -> %d parts, starts %v", s.name, d, len(cells), len(tl.starts[s.name]), tl.starts[s.name])
	}
	return tl
}

// f17Check = the f1-fill.sh checks of one call-T result (set s, depth d): the part starts, or the first miss.
func f17Check(t *testing.T, rows []map[string]string, s f17Set, d int) ([]uint64, error) {
	t.Helper()
	if len(rows) == 0 {
		return nil, fmt.Errorf("no rows")
	}
	if len(rows) > s.nmax {
		return nil, fmt.Errorf("%d parts > N_max %d", len(rows), s.nmax)
	}
	m := f17M(d)
	var starts []uint64
	var sum uint64
	for p, r := range rows {
		get := func(c string) uint64 { return f6Uint(t, r[c]) }
		sc := get("start_cell")
		switch {
		case r["set_name"] != s.name || get("d") != uint64(d):
			return nil, fmt.Errorf("row %d: set %s d %s, want %s d %d", p, r["set_name"], r["d"], s.name, d)
		case get("part") != uint64(p) || get("n_parts") != uint64(len(rows)) || get("n_max") != uint64(s.nmax):
			return nil, fmt.Errorf("row %d: part %s n_parts %s n_max %s", p, r["part"], r["n_parts"], r["n_max"])
		case get("cells_over") != 0:
			return nil, fmt.Errorf("part %d: %d cell(s) over the budget %s (max cell %s bytes)", p, get("cells_over"), r["budget"], r["max_cell"])
		case get("margin_ok") != 1 || get("u_over") != 0:
			return nil, fmt.Errorf("part %d: bytes %s margin_ok %s u_over %s", p, r["bytes"], r["margin_ok"], r["u_over"])
		case get("cover_rows") != get("org_rows"):
			return nil, fmt.Errorf("cover_rows %s != org_rows %s", r["cover_rows"], r["org_rows"])
		case sc >= 16*m:
			return nil, fmt.Errorf("part %d: start cell %d out of the grid (%d cells)", p, sc, 16*m)
		case p > 0 && sc <= starts[p-1]:
			return nil, fmt.Errorf("part %d: start %d <= part %d start %d (gap / overlap)", p, sc, p-1, starts[p-1])
		}
		starts = append(starts, sc)
		sum += get("rows")
	}
	if sum != f6Uint(t, rows[0]["cover_rows"]) {
		return nil, fmt.Errorf("the parts' rows %d != cover_rows %s", sum, rows[0]["cover_rows"])
	}
	starts[0] = 0 // part 0 has no lower atom: every key below its first cell (and every later row there) is in part 0
	return starts, nil
}

// f17Uuid = u with half 0 (first 8 bytes) or 1 (last 8) moved by delta (wraps): a UUID right below / above a cut in either half.
func f17Uuid(t *testing.T, u string, half int, delta int64) string {
	t.Helper()
	h := strings.ReplaceAll(u, "-", "")
	v, err := strconv.ParseUint(h[16*half : 16*half+16], 16, 64)
	if err != nil {
		t.Fatal(err)
	}
	v = uint64(int64(v) + delta)
	x := fmt.Sprintf("%016x", v)
	if half == 0 {
		h = x + h[16:]
	} else {
		h = h[:16] + x
	}
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// f17Expr = the cell expression and the f1k expression of the call-T raw scan at depth d (cut from the SIZE-13902-10 text itself).
func f17Expr(t *testing.T, d int) (string, string) {
	t.Helper()
	text := f17CallT(t, "run", d)
	a := strings.Index(text, fmt.Sprintf("SELECT toUInt64(arrayCount(c -> repo_id >= c, rc)) * %d + multiIf(", f17M(d)))
	k := strings.Index(text, "SELECT *, ")
	if a < 0 || k < 0 {
		t.Fatalf("SIZE-13902-10 D%d: no cell / f1k expression", d)
	}
	a += len("SELECT ")
	b := strings.Index(text[a:], " AS cell,")
	e := strings.Index(text[k:], " AS f1k FROM")
	if b < 0 || e < 0 {
		t.Fatalf("SIZE-13902-10 D%d: no cell / f1k alias", d)
	}
	return text[a : a+b], text[k+len("SELECT *, ") : k+e]
}

func f17RCSQL() string { return "[toUUID('" + strings.Join(f17RC[:], "'), toUUID('") + "')]" }

// TestFloor13902v17AtomsGolden (no ClickHouse): the part atoms of one fixed tiling (depth 3, starts 0, (1, 5), (3, 0), (15, ':'),
// N 4 of 5) = the text whose sha256 HARNESS-25 pins for f1-fill.sh (the same atoms in the lane fill and in this CI copy).
func TestFloor13902v17AtomsGolden(t *testing.T) {
	m := f17M(3)
	starts := []uint64{0, 1*m + 5, 3 * m, 15*m + 1001}
	var b strings.Builder
	for p := 0; p < 5; p++ {
		raw, sto := f17PartAtoms(starts, p, 3)
		fmt.Fprintf(&b, "%d\t%s\t%s\n", p, raw, sto)
	}
	sum := sha256.Sum256([]byte(b.String()))
	if got := hex.EncodeToString(sum[:]); got != f17AtomsGoldenSHA256 {
		t.Errorf("ATOMS golden sha256 %s, want %s (the f1-fill.sh text):\n%s", got, f17AtomsGoldenSHA256, b.String())
	} else {
		t.Logf("ATOMS golden = f1-fill.sh (sha256 %s):\n%s", got[:12], b.String())
	}
}

// f17StmtNum = the statement number of a label ("stmt46" -> 46).
func f17StmtNum(label string) int {
	n, err := strconv.Atoi(strings.TrimPrefix(label, "stmt"))
	if err != nil {
		panic(err)
	}
	return n
}

// f17Repos = n repo ids spread over the repo cells in both UUID halves (the K-measure fixture).
func f17Repos(n int) []string {
	var out []string
	for i := 0; i < n; i++ {
		out = append(out, fmt.Sprintf("%x%07x-0000-4000-%04x-%012x", i*16/n, i+1, 0x8000+i*0x3fff/n, i+1))
	}
	return out
}

// f17Synth = a synthetic tiling at depth d: N_max parts per set, the starts evenly over the grid (every part non-empty in key space).
func f17Synth(d int) f17Tiling {
	tl := f17Tiling{d: d, starts: map[string][]uint64{}}
	for _, s := range f17Sets {
		for p := 0; p < s.nmax; p++ {
			tl.starts[s.name] = append(tl.starts[s.name], uint64(p)*16*f17M(d)/uint64(s.nmax))
		}
	}
	return tl
}

// f17CellKey = a repo id and a run_id prefix whose rows fall in cell c (depth d): the repo cut C_i (the zero UUID in cell 0), and S_j + 'x'
// (' ' in run cell 0, 'z' in the ':' cell).
func f17CellKey(c uint64, d int) (string, string) {
	m := f17M(d)
	i, j := c/m, c%m
	repo := "00000000-0000-0000-0000-000000000000"
	if i > 0 {
		repo = f17RC[i-1]
	}
	switch {
	case j == 0:
		return repo, " "
	case j == m-1:
		return repo, "z"
	}
	return repo, f17S(j, d) + "x"
}

// f17SizeLog runs the call T of set s at depth d (T4) on the data now: rows, read_rows vs its own cap, peak, the f1-fill check (INFO).
func f17SizeLog(t *testing.T, ctx context.Context, conn driver.Conn, run *f6Run, phase string, s f17Set, d int) {
	t.Helper()
	got, err := run.query(phase+"-"+s.name, "callT", f17CallT(t, s.name, d), 4, nil)
	comment := run.log[len(run.log)-1].comment
	run.log = run.log[:len(run.log)-1]
	if ferr := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); ferr != nil {
		t.Fatal(ferr)
	}
	q := f6QueryLog(t, ctx, conn, comment)
	if err != nil || len(got) == 0 {
		t.Errorf("%s %s call T D%d: rows %d err %v", phase, s.name, d, len(got), err)
		return
	}
	capRows := f6Uint(t, got[0]["read_rows_cap"])
	st, cerr := f17Check(t, got, s, d)
	t.Logf("F1-SIZE %s %s D%d: %d parts, read_rows %d (cap %d), peak %d, f1-fill check: starts %v, %v", phase, s.name, d, len(got), q.read, capRows, q.memory, st, cerr)
	if q.read > capRows {
		t.Errorf("F1-SIZE %s %s D%d: read_rows %d > its read_rows_cap %d", phase, s.name, d, q.read, capRows)
	}
}

// TestFloor13902v17F1CoverEveryRowInOnePart (acp (1), PLAN-13902-38-12; PLAN-13902-38-10 s6 F1-COVER): planted repo ids at every cut C_h,
// right below and above it in each UUID half, the zero and the max UUID, 200 random UUIDs; planted run ids '', ' ', '/', digits of every
// length, each S_j (depth 3) and one byte below / above it, non-digit and non-ASCII ids; in every raw and stored table of the 3 sets.
// WANT: the C_h are in h order in ClickHouse; every row in exactly one repo cell, the cell index non-decreasing ORDER BY repo_id, each C_h
// opens cell h; the call-T cell expression = the definition (the count of the constants <= the key) at depth 3 and 4; for 2 tilings (the
// call-T cells grouped to N_max, and one part per non-empty cell, max 120) every row of every table in exactly ONE part and in the part
// its cell names; the same after a second plant inserted after the tilings (new rows fall in fixed cells).
func TestFloor13902v17F1CoverEveryRowInOnePart(t *testing.T) {
	t.Skip("method (B) (PLAN-13902-38-15 s6): the F1 run-cell / range shape is VOID; SIZE-13902-11 cells (floor13902_18) replace it")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	f3Pin(t, "SIZE-13902-10", f17Size, f17SizeSHA256)
	tables := map[string]bool{}
	for _, s := range f17Sets {
		for _, x := range append(append([]string(nil), s.raws...), s.stores...) {
			tables[x] = true
		}
	}
	conn := f3Schema(t, ctx, tables)
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	rc := f17RCSQL()
	var sorted uint8
	if err := conn.QueryRow(ctx, "SELECT toUInt8(arraySort("+rc+") = "+rc+")").Scan(&sorted); err != nil {
		t.Fatal(err)
	}
	if sorted != 1 {
		t.Fatalf("COVER-ORDER: arraySort(C_1..C_15) != C_1..C_15 in ClickHouse (the h order)")
	}
	t.Logf("COVER-ORDER: arraySort(C_1..C_15) = C_1..C_15 (the h order) in ClickHouse")
	repos := []string{"00000000-0000-0000-0000-000000000000", "ffffffff-ffff-ffff-ffff-ffffffffffff"}
	for _, c := range f17RC {
		repos = append(repos, c, f17Uuid(t, c, 1, -1), f17Uuid(t, c, 1, 1), f17Uuid(t, c, 0, -1), f17Uuid(t, c, 0, 1))
	}
	runs := []string{"", " ", "/", "0", "00", "000", "0000", "000z", "009", "01", "1", "1-", "12a", "100", "0999", "1000", "1234", "12345",
		"12345678901", "9", "99", "999", "9999", "99999", "999z", "9a", ":", "a", "Z", "~", "é"}
	for _, j := range []uint64{1, 2, 10, 11, 100, 101, 500, 999, 1000} {
		s := f17S(j, 3)
		runs = append(runs, s, s+"/", s[:2]+string(s[2]-1)+"~", s+"x")
	}
	lit := func(xs []string) string { return "['" + strings.Join(xs, "', '") + "']" }
	plant := func(salt int) {
		for _, s := range f17Sets {
			for _, table := range s.raws {
				f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO %s (org_id, repo_id, run_id, last_synced) SELECT '%s', r, s, toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM (SELECT arrayJoin(arrayConcat(arrayMap(x -> toUUID(x), %s), arrayMap(i -> generateUUIDv4(i + %d), range(200)))) AS r) AS a CROSS JOIN (SELECT arrayJoin(%s) AS s) AS b",
					table, fOrg, lit(repos), salt, lit(runs)))
			}
			for _, table := range s.stores {
				f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO %s (org_id, repo_id, day, computed_at) SELECT '%s', r, toDate('2026-10-01'), toDateTime('2026-10-02 00:00:00', 'UTC') FROM (SELECT arrayJoin(arrayConcat(arrayMap(x -> toUUID(x), %s), arrayMap(i -> generateUUIDv4(i + %d), range(200)))) AS r)",
					table, fOrg, lit(repos), salt))
			}
		}
	}
	plant(1)
	one := func(q string) uint64 {
		var v uint64
		if err := conn.QueryRow(ctx, q).Scan(&v); err != nil {
			t.Fatalf("%v\n%s", err, q)
		}
		return v
	}
	where := " WHERE startsWith(org_id, 'f0f0f0f0')"
	cellOf := "arrayCount(x -> repo_id >= x, rc)"
	var preds []string
	for h := 0; h < 16; h++ {
		var a []string
		if h > 0 {
			a = append(a, "repo_id >= "+f17U(uint64(h)))
		}
		if h < 15 {
			a = append(a, "repo_id < "+f17U(uint64(h+1)))
		}
		preds = append(preds, "toUInt8("+strings.Join(a, " AND ")+")")
	}
	notOne := one("SELECT countIf(arraySum([" + strings.Join(preds, ", ") + "]) != 1) FROM test_suite_results" + where)
	desc := one("WITH " + rc + " AS rc SELECT countIf(c < pc) FROM (SELECT " + cellOf + " AS c, lagInFrame(" + cellOf + ") OVER (ORDER BY repo_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS pc FROM test_suite_results" + where + ")")
	opens := one("WITH " + rc + " AS rc SELECT countIf(" + cellOf + " != indexOf(rc, repo_id)) FROM test_suite_results" + where + " AND has(rc, repo_id)")
	if notOne != 0 || desc != 0 || opens != 0 {
		t.Errorf("COVER-REPO: rows in != 1 repo cell %d, cell index falling ORDER BY repo_id %d, C_h not opening cell h %d (want 0 0 0)", notOne, desc, opens)
	} else {
		t.Logf("COVER-REPO: every row in exactly 1 of the 16 repo cells, the cell index non-decreasing ORDER BY repo_id, each C_h opens cell h")
	}
	hist, err := conn.Query(ctx, "WITH "+rc+" AS rc SELECT toUInt64("+cellOf+") AS c, uniqExact(repo_id) FROM test_suite_results"+where+" GROUP BY c ORDER BY c")
	if err != nil {
		t.Fatal(err)
	}
	var hs []string
	for hist.Next() {
		var c, n uint64
		if err := hist.Scan(&c, &n); err != nil {
			t.Fatal(err)
		}
		hs = append(hs, fmt.Sprintf("%d:%d", c, n))
	}
	_ = hist.Close()
	t.Logf("COVER-REPO cells (cell:repos, 200 random v4 UUIDs + the plants): %s", strings.Join(hs, " "))
	for _, d := range []int{3, 4} {
		cell, f1k := f17Expr(t, d)
		def := fmt.Sprintf("%s * %d + arrayCount(s -> run_id >= s, arrayConcat(arrayMap(x -> leftPad(toString(x), %d, '0'), range(%d)), [':']))", cellOf, f17M(d), d, f17M(d)-2)
		q := "WITH " + rc + " AS rc SELECT countIf(" + cell + " != " + def + ") FROM (SELECT *, " + f1k + " AS f1k FROM test_suite_results" + where + ")"
		if bad := one(q); bad != 0 {
			t.Errorf("COVER-RUN D%d: %d rows whose call-T cell != the definition", d, bad)
		} else {
			t.Logf("COVER-RUN D%d: the call-T cell = I x %d + the count of S_j <= run_id for every planted row (%d run ids x %d repos)", d, f17M(d), len(runs), len(repos)+200)
		}
	}
	cells := map[string][]f17Cell{}
	tilings := map[string]f17Tiling{"grouped": {d: 3, starts: map[string][]uint64{}}, "every-cell": {d: 3, starts: map[string][]uint64{}}}
	for _, s := range f17Sets {
		cells[s.name] = f17Cells(t, run, s, 3)
		tilings["grouped"].starts[s.name] = f17Group(cells[s.name], s.nmax)
		var all []uint64
		step := (len(cells[s.name]) + 119) / 120
		for i := 0; i < len(cells[s.name]); i += step {
			c := cells[s.name][i].cell
			if i == 0 {
				c = 0
			}
			all = append(all, c)
		}
		tilings["every-cell"].starts[s.name] = all
	}
	check := func(phase string) {
		for _, name := range []string{"grouped", "every-cell"} {
			tl := tilings[name]
			for _, s := range f17Sets {
				st := tl.starts[s.name]
				var sts []string
				for _, x := range st {
					sts = append(sts, fmt.Sprint(x))
				}
				var rv, sv []string
				for p := range st {
					raw, sto := f17PartAtoms(st, p, 3)
					rv = append(rv, "toUInt8("+raw+")")
					sv = append(sv, "toUInt8("+sto+")")
				}
				cell, f1k := f17Expr(t, 3)
				for _, table := range append(append([]string(nil), s.raws...), s.stores...) {
					isRaw := table == s.raws[0] || (len(s.raws) > 1 && table == s.raws[1])
					v, c, src := strings.Join(sv, ", "), cellOf+fmt.Sprintf(" * %d", f17M(3)), table+where
					if isRaw {
						v, c, src = strings.Join(rv, ", "), cell, "(SELECT *, "+f1k+" AS f1k FROM "+table+where+")"
					}
					q := "WITH " + rc + " AS rc, [" + strings.Join(sts, ", ") + "] AS st SELECT count(), countIf(arraySum(v) != 1), countIf(indexOf(v, toUInt8(1)) != arrayCount(x -> x <= cell, st)) FROM (SELECT [" + v + "] AS v, " + c + " AS cell FROM " + src + ")"
					var n, notOne, wrong uint64
					if err := conn.QueryRow(ctx, q).Scan(&n, &notOne, &wrong); err != nil {
						t.Fatalf("COVER %s %s %s %s: %v", phase, name, s.name, table, err)
					}
					if n == 0 || notOne != 0 || wrong != 0 {
						t.Errorf("COVER %s %s %s %s: %d rows, %d not in exactly 1 part, %d not in the part of their cell (want > 0, 0, 0)", phase, name, s.name, table, n, notOne, wrong)
					} else {
						t.Logf("COVER %s %s %s %s: %d rows, each in exactly 1 of %d parts = the part of its cell", phase, name, s.name, table, n, len(st))
					}
				}
			}
		}
	}
	check("T")
	plant(2)
	check("AFTER-T")
	run.checkLog("")
}

// TestFloor13902v17F1RangeReadFallsWithN (pm (3) / (4), PLAN-13902-38-10 s6 F1-FALLS + F1-EDGE): 3 repos hold every row (the prod shape),
// numeric run ids; test_suite_results and ci_pipeline_runs, 3.6 M rows each in 3 data parts. Tilings N 4 and N 8 from the call-T cells
// (depth 3). Per part, at T1 / T2 / T4 / T16, the F1 raw atom read with FINAL as the floor reads it: query_log read_rows and peak. WANT:
// read_rows <= the rows in the part + edge (edge = 3 x 8192 x active parts x the repos in the part at T > 1, 2 x at T1); the parts hold
// every org row once (cover); (max over parts of read - edge) at N 8 <= 0.6 x the same at N 4, every T. The peak per T is printed.
func TestFloor13902v17F1RangeReadFallsWithN(t *testing.T) {
	t.Skip("method (B) (PLAN-13902-38-15 s6): the F1 run-cell / range shape is VOID; SIZE-13902-11 cells (floor13902_18) replace it")
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	conn := f3Schema(t, ctx, map[string]bool{"test_suite_results": true, "ci_pipeline_runs": true})
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	repos := []string{"30000000-1111-4000-8a00-000000000001", "70000000-2222-4000-9900-000000000002", "c0000000-3333-4000-b100-000000000003"}
	runID := "toString(rand(10) % 60000)"
	f6Scale(t, ctx, conn, "test_suite_results", 3600000, 3, 7700, repos, map[string]string{"run_id": runID, "suite_id": "concat('s', toString(rand(11) % 50))"}, "")
	f6Scale(t, ctx, conn, "ci_pipeline_runs", 3600000, 3, 7800, repos, map[string]string{"run_id": runID}, "")
	for _, set := range []string{"run", "stmt2"} {
		s := f17SetByName(set)
		table := s.raws[0]
		cells := f17Cells(t, run, s, 3)
		var orgRows, parts uint64
		if err := conn.QueryRow(ctx, "SELECT count() FROM "+table+" WHERE startsWith(org_id, 'f0f0f0f0')").Scan(&orgRows); err != nil {
			t.Fatal(err)
		}
		if err := conn.QueryRow(ctx, "SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = ?", table).Scan(&parts); err != nil {
			t.Fatal(err)
		}
		worst := map[string]int64{}
		for _, n := range []int{4, 8} {
			starts := f17Group(cells, n)
			var cover uint64
			for p := range starts {
				raw, _ := f17PartAtoms(starts, p, 3)
				var c, repoN uint64
				if err := conn.QueryRow(ctx, "SELECT count(), uniqExact(repo_id) FROM "+table+" WHERE startsWith(org_id, 'f0f0f0f0') AND "+raw).Scan(&c, &repoN); err != nil {
					t.Fatalf("FALLS %s N %d part %d count: %v", table, n, p, err)
				}
				cover += c
				main := "SELECT repo_id, min(toDate(started_at)) AS f, count() AS rows_out FROM " + table + " FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND " + raw + " GROUP BY repo_id"
				for _, threads := range []int{1, 2, 4, 16} {
					phase := fmt.Sprintf("FALLS-%s-N%d-P%d-T%d", table, n, p, threads)
					if _, err := run.query(phase, "falls", main, threads, nil); err != nil {
						t.Fatalf("%s: %v", phase, err)
					}
					comment := run.log[len(run.log)-1].comment
					run.log = run.log[:len(run.log)-1]
					if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
						t.Fatal(err)
					}
					q := f6QueryLog(t, ctx, conn, comment)
					g := uint64(3)
					if threads == 1 {
						g = 2
					}
					edge := g * 8192 * parts * repoN
					t.Logf("RANGE-READ %s N %d part %d T%d: rows in range %d (repos %d), read_rows %d, edge %d, peak %d, %d ms", table, n, p, threads, c, repoN, q.read, edge, q.memory, q.ms)
					if q.read > c+edge {
						t.Errorf("F1-EDGE %s N %d part %d T%d: read_rows %d > rows in range %d + edge %d (STOP: no widening without a ruling)", table, n, p, threads, q.read, c, edge)
					}
					key := fmt.Sprintf("%d T%d", n, threads)
					if v := int64(q.read) - int64(edge); v > worst[key] {
						worst[key] = v
					}
				}
			}
			if cover != orgRows {
				t.Errorf("F1-COVER %s N %d: the parts hold %d rows, the org %d", table, n, cover, orgRows)
			} else {
				t.Logf("F1-COVER %s N %d: the %d parts (starts %v) hold all %d org rows", table, n, len(starts), starts, orgRows)
			}
		}
		for _, threads := range []int{1, 2, 4, 16} {
			a, b := worst[fmt.Sprintf("4 T%d", threads)], worst[fmt.Sprintf("8 T%d", threads)]
			ratio := float64(b) / float64(a+1)
			t.Logf("F1-FALLS %s T%d: max part (read - edge) N 4 %d, N 8 %d, ratio %.3f (WANT <= 0.6)", table, threads, a, b, ratio)
			if a <= 0 || ratio > 0.6 {
				t.Errorf("F1-FALLS %s T%d: (read - edge) N 8 / N 4 = %.3f (N 4 %d), want <= 0.6 and N 4 > 0", table, threads, ratio, a)
			}
		}
	}
	run.checkLog("")
}

// TestFloor13902v17F1SizeSkewAndOrgMarks (pm (2), acp (2) / (3), PLAN-13902-38-10 s4 / s6 F1-SIZE + F1-SKEW, PLAN-13902-38-11):
// SIZE: the exact SIZE-13902-10 calls (12) on CI data (5 repos, numeric and other run ids, >= 3 data parts per table) at max_threads 1 /
// 2 / 4 / 16: rows, read_rows <= its read_rows_cap, peak <= its own memory bound (160 x min(16 x M, rows) + B), the cell groups and the
// bytes per group printed, the worst T named; the f1-fill checks pass at depth 3 and the filled FLOOR-13902-17 parts run (T4); the
// cost gate (>= 0), the memory term (x 2^30 / 160) and max_threads 17 STOP with code 395 before the scan.
// SKEW: a heavy repo whose run ids share ONE 3-digit cell: depth 3 has a cell over the budget (f1-fill STOP at D 3), depth 4 fits.
// ORG marks: 3 rows of a second org under the prefix inside a granule that starts with another org (and before the f0 org's last row):
// the mark check passes, the row-level ORG-1 of the floor statement says orgs 2 (lib STOP); 9,000 rows of that org in their own part:
// call T and the floor part STOP-ORG-MARKS (code 395, ExceptionBeforeStart). A single key with more bytes than the budget: STOP at
// every depth (last: it stays in the table).
func TestFloor13902v17F1SizeSkewAndOrgMarks(t *testing.T) {
	t.Skip("method (B) (PLAN-13902-38-15 s6): the F1 run-cell / range shape is VOID; SIZE-13902-11 cells (floor13902_18) replace it")
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	f3Pin(t, "SIZE-13902-10", f17Size, f17SizeSHA256)
	tables := map[string]bool{}
	for _, s := range f17Sets {
		for _, x := range append(append([]string(nil), s.raws...), s.stores...) {
			tables[x] = true
		}
	}
	conn := f3Schema(t, ctx, f6Tables())
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	repos := []string{"20000000-0000-4000-8800-000000000001", "50000000-0000-4000-9400-000000000002", "90000000-0000-4000-a400-000000000003",
		"d0000000-0000-4000-b400-000000000004", "f8000000-0000-4000-bf00-000000000005"}
	runID := "if(rand(10) % 10 = 0, concat('gl-', toString(rand(18) % 900)), toString(rand(19) % 200000))"
	for table := range tables {
		n := 4000
		if table == "test_suite_results" || table == "ci_pipeline_runs" || table == "coverage_snapshots" {
			n = 300000
		}
		f6Scale(t, ctx, conn, table, n, 3, 5100, repos, map[string]string{"run_id": runID}, "")
	}
	one := func(phase, text string, threads int) ([]map[string]string, f6QL, error) {
		got, err := run.query(phase, "callT", text, threads, nil)
		comment := run.log[len(run.log)-1].comment
		run.log = run.log[:len(run.log)-1]
		if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
			t.Fatal(err)
		}
		return got, f6QueryLog(t, ctx, conn, comment), err
	}
	var setRows uint64
	for _, s := range f17Sets {
		for d := 3; d <= 6; d++ {
			text := f17CallT(t, s.name, d)
			var rows uint64
			if err := conn.QueryRow(ctx, "SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('"+strings.Join(append(append([]string(nil), s.raws...), s.stores...), "', '")+"')").Scan(&rows); err != nil {
				t.Fatal(err)
			}
			setRows = rows
			groups := rows
			if g := 16 * f17M(d); g < groups {
				groups = g
			}
			bound := 160*groups + 402653184
			worstT, worstPeak := 0, uint64(0)
			for _, threads := range []int{1, 2, 4, 16} {
				phase := fmt.Sprintf("SIZE-%s-D%d-T%d", s.name, d, threads)
				got, q, err := one(phase, text, threads)
				if err != nil {
					t.Fatalf("%s: %v", phase, err)
				}
				var cells uint64
				for _, r := range got {
					cells += f6Uint(t, r["cells"])
				}
				capRows := f6Uint(t, got[0]["read_rows_cap"])
				t.Logf("F1-SIZE %s: %d parts, %d non-empty cells, read_rows %d <= cap %d, peak %d (bound %d = 160 x %d groups + B; peak / cells %.0f B), %d chars, %d ms",
					phase, len(got), cells, q.read, capRows, q.memory, bound, groups, float64(q.memory)/float64(cells+1), len(text), q.ms)
				if len(q.types) != 1 || q.types[0] != "QueryFinish" || q.read > capRows || q.memory > bound {
					t.Errorf("F1-SIZE %s: query_log %v read_rows %d (cap %d), peak %d (bound %d)", phase, q.types, q.read, capRows, q.memory, bound)
				}
				if q.memory > worstPeak {
					worstT, worstPeak = threads, q.memory
				}
				if threads == 4 {
					if st, err := f17Check(t, got, s, d); err != nil {
						t.Logf("F1-SIZE %s: f1-fill check STOP: %v", phase, err)
					} else {
						t.Logf("F1-SIZE %s: f1-fill checks pass, %d parts, starts %v", phase, len(st), st)
					}
				}
			}
			t.Logf("F1-SIZE %s D%d: worst T%d (peak %d)", s.name, d, worstT, worstPeak)
		}
	}
	// the f1-fill path end to end: depth 3 tiling of every set from call T (real budgets), FLOOR-13902-17 filled, every non-tail part at T4
	tl := f17Tiling{d: 3, starts: map[string][]uint64{}}
	for _, s := range f17Sets {
		got, _, err := one("FILL-"+s.name, f17CallT(t, s.name, 3), 4)
		if err != nil {
			t.Fatalf("FILL %s: %v", s.name, err)
		}
		st, err := f17Check(t, got, s, 3)
		if err != nil {
			t.Fatalf("FILL %s D3: f1-fill check STOP on the CI data: %v", s.name, err)
		}
		tl.starts[s.name] = st
	}
	forms := f17FillAll(f6Split(t), tl)
	for _, s := range f17Sets {
		for p, label := range s.labels {
			if p >= len(tl.starts[s.name]) {
				continue
			}
			got, err := run.query("FILLED-T4", label, f6Fill(t, forms[label], "2020-01-01", f3RunDayN), 4, nil)
			if err != nil {
				t.Errorf("FILLED %s (part %d of %s): %v", label, p, s.name, err)
				continue
			}
			t.Logf("FILLED %s (part %d of %d of %s): %d rows", label, p, len(tl.starts[s.name]), s.name, len(got))
		}
	}
	run.checkLog("")
	// FIRES of call T: cost gate >= 0, memory term x 2^30 / 160, max_threads 17
	for _, s := range f17Sets {
		text := f17CallT(t, s.name, 3)
		fires := []struct {
			name, text, want string
			threads          int
		}{
			{"COST", f6ReplaceNth(t, text, "(SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE'))", "(SELECT throwIf(read_rows_cap >= 0, 'STOP-COST-GATE'))", 0, 1), "STOP-COST-GATE", 4},
			{"MEM", f6ReplaceNth(t, text, "(160 * least(", "(1073741824 * least(", 0, 1), "STOP-MEM-GATE", 4},
			{"THREADS", text, "STOP-MEM-GATE", 17},
		}
		for _, f := range fires {
			_, q, err := one("SIZE-FIRE-"+f.name+"-"+s.name, f.text, f.threads)
			if err == nil || !strings.Contains(err.Error(), f.want) || !strings.Contains(err.Error(), "395") || len(q.types) != 1 || q.types[0] != "ExceptionBeforeStart" {
				t.Errorf("SIZE-FIRE-%s %s: err %v, query_log %v, want code 395 %s before start", f.name, s.name, err, q.types, f.want)
			} else {
				t.Logf("SIZE-FIRE-%s %s: code 395 %s, ExceptionBeforeStart, read_rows %d", f.name, s.name, f.want, q.read)
			}
		}
	}
	// SKEW: 120,000 test_suite_results rows of one repo whose run ids all start with '777' (one depth-3 cell, ten depth-4 cells)
	f6Scale(t, ctx, conn, "test_suite_results", 120000, 1, 5200, []string{repos[1]}, map[string]string{"run_id": "concat('777', toString(rand(20) % 10), '-', toString(rand(21) % 100000))"}, "")
	run3, _, err := one("SKEW-D3", f17CallT(t, "run", 3), 4)
	if err != nil {
		t.Fatalf("SKEW D3: %v", err)
	}
	if _, err := f17Check(t, run3, f17SetByName("run"), 3); err == nil || !strings.Contains(err.Error(), "over the budget") {
		t.Errorf("F1-SKEW D3: f1-fill check %v, want a cell over the budget", err)
	} else {
		t.Logf("F1-SKEW D3: STOP as wanted: %v", err)
	}
	run4, _, err := one("SKEW-D4", f17CallT(t, "run", 4), 4)
	if err != nil {
		t.Fatalf("SKEW D4: %v", err)
	}
	if st, err := f17Check(t, run4, f17SetByName("run"), 4); err != nil {
		t.Errorf("F1-SKEW D4: f1-fill check %v, want a fit (the heavy cell refined into 10)", err)
	} else {
		t.Logf("F1-SKEW D4: fits in %d parts, starts %v", len(st), st)
	}
	// ORG marks (a): 3 rows of a second org (prefix f0f0f0f0, sorts before the f0 org) in one granule that starts with an e0 row and ends
	// with an f0 row (one INSERT, one part): no mark of it under the prefix -> the mark check passes; its stored row -> orgs 2 in stmt5.
	second := "f0f0f0f0-0000-0000-0000-000000000000"
	f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, last_synced) SELECT o, toUUID('%s'), toString(number), 's', toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM (SELECT arrayJoin(arrayConcat(arrayWithConstant(100, '%s'), arrayWithConstant(3, '%s'), arrayWithConstant(100, '%s'))) AS o, number FROM numbers(1))",
		repos[0], eOrg, second, fOrg))
	f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO testops_test_metrics_daily (org_id, repo_id, day, computed_at) VALUES ('%s', '%s', '2026-10-05', '2026-10-06 00:00:00')", second, repos[0]))
	if _, _, err := one("ORG-MARKS-FEW", f17CallT(t, "run", 3), 4); err != nil {
		t.Errorf("ORG-MARKS few rows inside another org's granule: call T err %v, want a pass (not seen at mark level)", err)
	} else {
		t.Logf("ORG-MARKS few rows inside another org's granule: call T passes the mark check (as planned: the row-level ORG-1 catches it)")
	}
	label := f17SetByName("run").labels[0]
	got, err := run.query("ORG-ROWS", label, f6Fill(t, forms[label], "2020-01-01", f3RunDayN), 4, nil)
	if err != nil || len(got) == 0 || got[0]["orgs"] != "2" {
		t.Errorf("ORG-ROWS %s: err %v, orgs %v, want orgs 2 (lib STOP ORG-1)", label, err, got)
	} else {
		t.Logf("ORG-ROWS %s: orgs 2 (the row-level ORG-1 sees the second org; lib floor_check STOPs)", label)
	}
	// ORG marks (b): 9,000 rows of the second org in their own part (its own marks) -> STOP-ORG-MARKS before the scan
	f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, last_synced) SELECT '%s', toUUID('%s'), toString(number), 's', toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM numbers(9000)", second, repos[0]))
	if _, q, err := one("ORG-MARKS-CALLT", f17CallT(t, "run", 3), 4); err == nil || !strings.Contains(err.Error(), "STOP-ORG-MARKS") || len(q.types) != 1 || q.types[0] != "ExceptionBeforeStart" {
		t.Errorf("ORG-MARKS call T: err %v, query_log %v, want code 395 STOP-ORG-MARKS before start", err, q.types)
	} else {
		t.Logf("ORG-MARKS call T: code 395 STOP-ORG-MARKS, ExceptionBeforeStart, read_rows %d", q.read)
	}
	if _, err := run.query("ORG-MARKS-FLOOR", label, f6Fill(t, forms[label], "2020-01-01", f3RunDayN), 4, nil); err == nil || !strings.Contains(err.Error(), "STOP-ORG-MARKS") {
		t.Errorf("ORG-MARKS %s: err %v, want code 395 STOP-ORG-MARKS", label, err)
	} else {
		t.Logf("ORG-MARKS %s: code 395 STOP-ORG-MARKS", label)
	}
	// SINGLE KEY: 180,000 versions of one ci_pipeline_runs key (one cell at every depth) > the stmt2 budget: STOP at every depth
	f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, status, started_at, last_synced) SELECT '%s', toUUID('%s'), '4242', concat('s', toString(number), repeat('y', 64)), toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + number FROM numbers(180000)", fOrg, repos[2]))
	for d := 3; d <= 6; d++ {
		got, _, err := one(fmt.Sprintf("SINGLE-KEY-D%d", d), f17CallT(t, "stmt2", d), 4)
		if err != nil {
			t.Fatalf("SINGLE-KEY D%d: %v", d, err)
		}
		if _, err := f17Check(t, got, f17SetByName("stmt2"), d); err == nil || !strings.Contains(err.Error(), "over the budget") {
			t.Errorf("F1-SKEW single key D%d: f1-fill check %v, want a cell over the budget (STOP)", d, err)
		} else {
			t.Logf("F1-SKEW single key D%d: STOP as wanted: %v", d, err)
		}
	}
	t.Logf("SIZE set rows (last set): %d", setRows)
	run.checkLog("")
}
