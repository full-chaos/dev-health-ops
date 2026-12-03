//go:build integration

package chmigrate_test

import (
	"context"
	"strings"
	"testing"
	"time"
)

// Throwaway stand-in execution of SIZE-13902-9 call 0 (CHAOS-13902, card -39; PLAN-13902-38-9 step 1, acp YES): not for merge.
// f16Size0 = the lane file SIZE-13902-9.sql with the org prefix swapped (sha256 pinned). The cells run its ONE statement (the card cut:
// from the "-- stmt0 " line to "ORDER BY set_name;") on CI ClickHouse and print the out rows and the sent length.
const f16Size0SHA256 = "f2298b9f4fc39f7ddfab124d537bae444ada5005225d1529bc71845b5c1771e4"

const f16Size0 = `-- SIZE-13902-9 (call 0 only, PLAN-13902-38-9 step 1; acp YES 53bb04c03599): pre-read of CHAOS-13902 card -39, ClickHouse, SELECT only, numbers
--   only. Lane l13902-38 (lead fcsup), 2026-12-03. Prod: NOT EXECUTED. pm runs this ONE statement twice, >= 10 min apart, before any fill
--   (acp (iii)): WANT 3 rows each time, the same bounds_hash per set in both runs (else the index form is not usable for that set: F1).
--   Calls 1-7 of SIZE-13902-9 come with stage 2 (a new name then).
-- stmt0 SIZE call 0 (metadata only): mergeTreeIndex exists and this user may read it; per set the N-cut bounds_hash of the index bounds.
--   Sets: run = test_suite_results N 20 (the test-suite run parts), stmt2 = ci_pipeline_runs N 10, stmt6 = ci_pipeline_runs N 7 (coverage_snapshots
--   takes the same cuts). A unit = one mark of the org: (repo_id, run_id, rows_in_granule); the cut k of N = the first unit whose cumulative
--   rows pass k / N of the org's rows; bounds_hash = cityHash64(N, the N - 1 cut keys (repo_id, run_id)). Out: numbers only (no id).
--   Cost cap n_rep x (2 x marks + 3 x P + 4) (marks = sum(marks) of the 2 bounds tables, system.parts; P = the database's parts rows),
--   memory gate 128 x marks + B. Any error (unknown function, ACCESS_DENIED), STOP-COST-GATE, STOP-MEM-GATE or a row count != 3 = STOP.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT count() FROM system.parts WHERE database = currentDatabase()) AS p_rows,
  (SELECT (sum(marks), countIf(table = 'test_suite_results'), countIf(table = 'ci_pipeline_runs')) FROM system.parts
     WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'ci_pipeline_runs')) AS pm,
  (SELECT n_rep * (2 * tupleElement(pm, 1) + 3 * p_rows + 4)) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (128 * tupleElement(pm, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT arraySort(groupArray((repo_id, run_id, toUInt64(rows_in_granule)))) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results')
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS u_tsr,
  (SELECT arraySort(groupArray((repo_id, run_id, toUInt64(rows_in_granule)))) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs')
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS u_cpr
SELECT x.set_name AS set_name, x.tbl AS tbl, x.n AS n, length(x.u) AS org_marks, arraySum(arrayMap(e -> tupleElement(e, 3), x.u)) AS org_rows,
  x.ap AS active_parts,
  cityHash64(x.n, arrayMap(k -> (tupleElement(arrayElement(x.u, arrayFirstIndex(c -> c * x.n > arrayElement(arrayCumSum(arrayMap(e -> tupleElement(e, 3), x.u)), length(x.u)) * k,
    arrayCumSum(arrayMap(e -> tupleElement(e, 3), x.u)))), 1), tupleElement(arrayElement(x.u, arrayFirstIndex(c -> c * x.n > arrayElement(arrayCumSum(arrayMap(e -> tupleElement(e, 3), x.u)),
    length(x.u)) * k, arrayCumSum(arrayMap(e -> tupleElement(e, 3), x.u)))), 2)), range(1, toUInt64(x.n)))) AS bounds_hash,
  cityHash64(hostName()) % 1000 AS replica_tag, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT 'run' AS set_name, 'test_suite_results' AS tbl, toUInt64(20) AS n, u_tsr AS u, tupleElement(pm, 2) AS ap
  UNION ALL SELECT 'stmt2', 'ci_pipeline_runs', toUInt64(10), u_cpr, tupleElement(pm, 3)
  UNION ALL SELECT 'stmt6', 'ci_pipeline_runs', toUInt64(7), u_cpr, tupleElement(pm, 3)
) AS x
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY set_name;
`

// f16Call0 = the card cut of call 0 (comment lines are sent) and its rows by set_name.
func f16Call0(t *testing.T, run *f6Run, phase string) (map[string]map[string]string, f6QL) {
	t.Helper()
	text := f16Size0[strings.Index(f16Size0, "-- stmt0 "):]
	text = text[:strings.Index(text, "ORDER BY set_name;")+len("ORDER BY set_name")]
	got, err := run.query(phase, "size0", text, 0, nil)
	if err != nil {
		t.Fatalf("%s: SIZE-13902-9 call 0: %v", phase, err)
	}
	comment := run.log[len(run.log)-1].comment
	run.log = run.log[:len(run.log)-1]
	if err := run.conn.Exec(run.ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatal(err)
	}
	q := f6QueryLog(t, run.ctx, run.conn, comment)
	out := map[string]map[string]string{}
	for _, r := range got {
		out[r["set_name"]] = r
		t.Logf("%s ROW set_name=%s tbl=%s n=%s org_marks=%s org_rows=%s active_parts=%s bounds_hash=%s replica_tag=%s read_rows_cap=%s",
			phase, r["set_name"], r["tbl"], r["n"], r["org_marks"], r["org_rows"], r["active_parts"], r["bounds_hash"], r["replica_tag"], r["read_rows_cap"])
	}
	if len(got) != 3 || out["run"] == nil || out["stmt2"] == nil || out["stmt6"] == nil {
		t.Fatalf("%s: %d rows %v, want 3 rows run / stmt2 / stmt6", phase, len(got), got)
	}
	capRows := f6Uint(t, out["run"]["read_rows_cap"])
	t.Logf("%s: %d chars sent (+1 ';'), query_log %v read_rows %d (cap %d), memory_usage %d", phase, len(text), q.types, q.read, capRows, q.memory)
	if len(text)+1 > 14000 || len(q.types) != 1 || q.types[0] != "QueryFinish" || q.read > capRows {
		t.Errorf("%s: %d chars, query_log %v read_rows %d, want <= 14,000 chars, [QueryFinish] and read_rows <= its cap %d", phase, len(text)+1, q.types, q.read, capRows)
	}
	return out, q
}

// TestFloor13902v16SizeCall0RunsOnCI: the exact call-0 text on CI data (3 repos, every row of a set in them; 3 data parts per table):
// 3 rows, org marks and rows > 0, a non-zero bounds_hash per set, read_rows <= its own cap; and its cost gate fires (code 395).
func TestFloor13902v16SizeCall0RunsOnCI(t *testing.T) {
	t.Skip("FLOOR-13902-17 (F1, pm ruling after SIZE-13902-9 call 0 run B = MOVED): the bounds forms of FLOOR-13902-16 are VOID; the F1 cells are in floor13902_17_f1_integration_test.go")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	f3Pin(t, "SIZE-13902-9", f16Size0, f16Size0SHA256)
	conn := f3Schema(t, ctx, map[string]bool{"test_suite_results": true, "ci_pipeline_runs": true})
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	repos := f6Repos("e2", 3)
	runID := "concat('r', toString(rand(10) % 60000))"
	f6Scale(t, ctx, conn, "test_suite_results", 300000, 3, 7900, repos, map[string]string{"run_id": runID}, "")
	f6Scale(t, ctx, conn, "ci_pipeline_runs", 300000, 3, 8000, repos, map[string]string{"run_id": runID}, "")
	out, _ := f16Call0(t, run, "CALL0")
	for _, set := range []string{"run", "stmt2", "stmt6"} {
		r := out[set]
		if f6Uint(t, r["org_marks"]) == 0 || f6Uint(t, r["org_rows"]) == 0 || r["bounds_hash"] == "0" || f6Uint(t, r["active_parts"]) == 0 {
			t.Errorf("CALL0 %s: row %v, want org marks / rows / active parts > 0 and a non-zero bounds_hash", set, r)
		}
	}
	text := f16Size0[strings.Index(f16Size0, "-- stmt0 "):]
	text = strings.Replace(text[:strings.Index(text, "ORDER BY set_name;")+len("ORDER BY set_name")], "throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')", "throwIf(read_rows_cap >= 0, 'STOP-COST-GATE')", 1)
	if _, err := run.query("CALL0-FIRE-COST", "size0", text, 0, nil); err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") || !strings.Contains(err.Error(), "395") {
		t.Errorf("CALL0-FIRE-COST: err %v, want code 395 STOP-COST-GATE", err)
	} else {
		t.Logf("CALL0-FIRE-COST: code 395 STOP-COST-GATE before any read")
	}
}

// TestFloor13902v16BoundsHashMovesOnMergeAndInsert (acp (iii), pm (5) detector part): call 0, then an INSERT of a new data part, then a
// MERGE (OPTIMIZE FINAL): the bounds_hash of each set moves with the marks (the floor lib then STOPs the set; that STOP is stage 2). An
// unchanged hash after a step must mean unchanged cut keys (checked by the cut count of the same query).
func TestFloor13902v16BoundsHashMovesOnMergeAndInsert(t *testing.T) {
	t.Skip("FLOOR-13902-17 (F1, pm ruling after SIZE-13902-9 call 0 run B = MOVED): the bounds forms of FLOOR-13902-16 are VOID; the F1 cells are in floor13902_17_f1_integration_test.go")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	conn := f3Schema(t, ctx, map[string]bool{"test_suite_results": true, "ci_pipeline_runs": true})
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	repos := f6Repos("e3", 3)
	runID := "concat('r', toString(rand(10) % 60000))"
	f6Scale(t, ctx, conn, "test_suite_results", 300000, 3, 8100, repos, map[string]string{"run_id": runID}, "")
	f6Scale(t, ctx, conn, "ci_pipeline_runs", 300000, 3, 8200, repos, map[string]string{"run_id": runID}, "")
	h0, _ := f16Call0(t, run, "MOVE-0")
	f6Scale(t, ctx, conn, "test_suite_results", 60000, 1, 8300, repos, map[string]string{"run_id": runID}, "")
	f6Scale(t, ctx, conn, "ci_pipeline_runs", 60000, 1, 8400, repos, map[string]string{"run_id": runID}, "")
	h1, _ := f16Call0(t, run, "MOVE-INSERT")
	for _, table := range []string{"test_suite_results", "ci_pipeline_runs"} {
		for _, q := range []string{"SYSTEM START MERGES " + table, "OPTIMIZE TABLE " + table + " FINAL", "SYSTEM STOP MERGES " + table} {
			if err := conn.Exec(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	h2, _ := f16Call0(t, run, "MOVE-MERGE")
	for _, set := range []string{"run", "stmt2", "stmt6"} {
		a, b, c := h0[set]["bounds_hash"], h1[set]["bounds_hash"], h2[set]["bounds_hash"]
		t.Logf("MOVE %s: bounds_hash %s -> insert %s -> merge %s; active parts %s -> %s -> %s", set, a, b, c, h0[set]["active_parts"], h1[set]["active_parts"], h2[set]["active_parts"])
		if a == b {
			t.Errorf("MOVE %s: the bounds_hash did not move on the INSERT of a new data part (%s): the detector cannot see it", set, a)
		}
		if b == c {
			t.Errorf("MOVE %s: the bounds_hash did not move on the MERGE (%s): the detector cannot see it", set, b)
		}
	}
}
