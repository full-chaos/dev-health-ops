//go:build integration

package chmigrate_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
)

// Throwaway exec proof for FLOOR-13902-16 (CHAOS-13902, card -39; PLAN-13902-38-7 / -8, acp ruling: bounds INSIDE each statement): not
// for merge. TestFloor13902v16RangeReadFallsWithN: a part = a key range on (repo_id, run_id) whose bounds are computed in the statement by
// a scalar subquery (variant "bytes": the grouped bytes per (repo_id, run_id) of the org's rows; variant "index": the primary index marks
// of the org, mergeTreeIndex, rows per granule), cut at p / N of the cumulative weight. The read is FINAL, as the floor raw arms. For
// test_suite_results and ci_pipeline_runs, N 4 and N 8, every part, T1 / T2 / T4 / T16: query_log read_rows / read_bytes / peak of the
// statement minus its bounds-only query = the main read. WANT (variant "bytes", enforced): every part's main read_rows <= the rows in its
// range + 2 x 8192 x the table's active parts (the boundary granules), the parts' rows in range sum to the org's rows (cover), and the
// max part main read_rows at N 8 <= 0.6 x the max at N 4 (the read falls with N). Variant "index": the same numbers, INFO.

// f16Range = the part atoms on (repo_id, run_id) for part p of n, bounds lo / hi from the WITH below (part 0: no lower atom; part n-1: no
// upper atom).
func f16Range(p, n int) string {
	var a []string
	if p > 0 {
		a = append(a, "(repo_id > tupleElement(lo, 1) OR (repo_id = tupleElement(lo, 1) AND run_id >= tupleElement(lo, 2)))")
	}
	if p < n-1 {
		a = append(a, "(repo_id < tupleElement(hi, 1) OR (repo_id = tupleElement(hi, 1) AND run_id < tupleElement(hi, 2)))")
	}
	if len(a) == 0 {
		return "1"
	}
	return strings.Join(a, " AND ")
}

// f16With = the bounds WITH of part p of n (variant "bytes" or "index"): units = the sorted (repo_id, run_id, weight) of the org; the part
// takes the units from the first one whose cumulative weight passes p / n of the total to (not incl.) the first that passes (p + 1) / n.
func f16With(variant, db, table string, cols []string, p, n int) string {
	units := fmt.Sprintf("SELECT repo_id AS r, run_id AS s, sum(byteSize(%s)) AS b FROM %s WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, run_id",
		strings.Join(cols, ", "), table)
	if variant == "index" {
		units = fmt.Sprintf("SELECT repo_id AS r, run_id AS s, toUInt64(rows_in_granule) AS b FROM mergeTreeIndex('%s', '%s') WHERE startsWith(org_id, 'f0f0f0f0')", db, table)
	}
	return "WITH (SELECT arraySort(groupArray((g.r, g.s, g.b))) FROM (" + units + ") AS g) AS units,\n" +
		"  arrayCumSum(arrayMap(x -> tupleElement(x, 3), units)) AS cs,\n" +
		"  arrayElement(cs, length(cs)) AS tot,\n" +
		fmt.Sprintf("  arrayFirstIndex(c -> c * %d > tot * %d, cs) AS lo_i,\n", n, p) +
		fmt.Sprintf("  arrayFirstIndex(c -> c * %d > tot * %d, cs) AS hi_i,\n", n, p+1) +
		"  arrayElement(units, lo_i) AS lo,\n" +
		"  arrayElement(units, hi_i) AS hi\n"
}

type f16Q struct {
	readRows, readBytes, memory uint64
}

func TestFloor13902v16RangeReadFallsWithN(t *testing.T) {
	t.Skip("FLOOR-13902-17 (F1, pm ruling after SIZE-13902-9 call 0 run B = MOVED): the bounds forms of FLOOR-13902-16 are VOID; the F1 cells are in floor13902_17_f1_integration_test.go")
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	conn := f3Schema(t, ctx, map[string]bool{"test_suite_results": true, "ci_pipeline_runs": true})
	var db string
	if err := conn.QueryRow(ctx, "SELECT currentDatabase()").Scan(&db); err != nil {
		t.Fatal(err)
	}
	// 3 repos hold every row (the prod shape of test_suite_results, PEAK-13902-8): the bounds must cut inside a repo by run_id.
	repos := f6Repos("e1", 3)
	runID := "concat('r', toString(rand(10) % 60000))"
	f6Scale(t, ctx, conn, "test_suite_results", 600000, 3, 7700, repos, map[string]string{"run_id": runID, "suite_id": "concat('s', toString(rand(11) % 50))"}, "")
	f6Scale(t, ctx, conn, "ci_pipeline_runs", 600000, 3, 7800, repos, map[string]string{"run_id": runID}, "")
	seq := 0
	query := func(text string, threads int) (f16Q, error) {
		seq++
		comment := fmt.Sprintf("f16-%d-%d", seq, time.Now().UnixNano())
		set := clickhouse.Settings{"log_comment": comment, "max_threads": threads}
		rows, err := conn.Query(clickhouse.Context(ctx, clickhouse.WithSettings(set)), text)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if err != nil {
			return f16Q{}, err
		}
		if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
			t.Fatal(err)
		}
		var q f16Q
		if err := conn.QueryRow(ctx, "SELECT read_rows, read_bytes, toUInt64(memory_usage) FROM system.query_log WHERE log_comment = ? AND type = 'QueryFinish' AND is_initial_query", comment).Scan(&q.readRows, &q.readBytes, &q.memory); err != nil {
			t.Fatalf("query_log %s: %v", comment, err)
		}
		return q, nil
	}
	for _, table := range []string{"test_suite_results", "ci_pipeline_runs"} {
		cols := f6Pairs[table]
		var orgRows, parts uint64
		if err := conn.QueryRow(ctx, "SELECT count() FROM "+table+" WHERE startsWith(org_id, 'f0f0f0f0')").Scan(&orgRows); err != nil {
			t.Fatal(err)
		}
		if err := conn.QueryRow(ctx, "SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = ?", table).Scan(&parts); err != nil {
			t.Fatal(err)
		}
		edge := 2 * 8192 * parts
		for _, variant := range []string{"bytes", "index"} {
			maxRead := map[int]uint64{}
			bad := 0
			for _, n := range []int{4, 8} {
				var inRange uint64
				for p := 0; p < n; p++ {
					with := f16With(variant, db, table, cols, p, n)
					atoms := f16Range(p, n)
					var c uint64
					if err := conn.QueryRow(ctx, with+"SELECT count() FROM "+table+" WHERE startsWith(org_id, 'f0f0f0f0') AND "+atoms).Scan(&c); err != nil {
						if variant == "index" {
							t.Logf("RANGE-READ %s %s: INFO variant not available: %v", table, variant, err)
							bad = -1
							break
						}
						t.Fatalf("RANGE-READ %s %s N %d part %d count: %v", table, variant, n, p, err)
					}
					inRange += c
					bq, err := query(with+"SELECT length(units)", 4)
					if err != nil {
						t.Fatalf("RANGE-READ %s %s bounds-only: %v", table, variant, err)
					}
					main := with + "SELECT repo_id, min(toDate(started_at)) AS f, count() AS rows_out FROM " + table + " FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND " + atoms + " GROUP BY repo_id"
					for _, threads := range []int{1, 2, 4, 16} {
						q, err := query(main, threads)
						if err != nil {
							t.Fatalf("RANGE-READ %s %s N %d part %d T%d: %v", table, variant, n, p, threads, err)
						}
						read := uint64(0)
						if q.readRows > bq.readRows {
							read = q.readRows - bq.readRows
						}
						t.Logf("RANGE-READ %s %s N %d part %d T%d: rows in range %d, main read_rows %d (statement %d - bounds %d), read_bytes %d, peak %d (bounds-only peak %d)",
							table, variant, n, p, threads, c, read, q.readRows, bq.readRows, q.readBytes-bq.readBytes, q.memory, bq.memory)
						if read > maxRead[n] {
							maxRead[n] = read
						}
						if read > c+edge {
							bad++
							if variant == "bytes" {
								t.Errorf("RANGE-READ %s bytes N %d part %d T%d: main read_rows %d > rows in range %d + edge %d (no pruning)", table, n, p, threads, read, c, edge)
							}
						}
					}
				}
				if bad < 0 {
					break
				}
				if inRange != orgRows {
					t.Errorf("RANGE-COVER %s %s N %d: the parts hold %d rows, the org %d", table, variant, n, inRange, orgRows)
				} else {
					t.Logf("RANGE-COVER %s %s N %d: the %d parts hold all %d org rows", table, variant, n, n, orgRows)
				}
			}
			if bad < 0 {
				continue
			}
			ratio := float64(maxRead[8]) / float64(maxRead[4]+1)
			t.Logf("RANGE-FALLS %s %s: max part main read_rows N 4 %d, N 8 %d, ratio %.3f (WANT <= 0.6), edge misses %d", table, variant, maxRead[4], maxRead[8], ratio, bad)
			if variant == "bytes" && ratio > 0.6 {
				t.Errorf("RANGE-FALLS %s bytes: the max part read at N 8 is %.3f x the N 4 max, want <= 0.6 (STOP: the bounds form does not prune)", table, ratio)
			}
		}
	}
}
