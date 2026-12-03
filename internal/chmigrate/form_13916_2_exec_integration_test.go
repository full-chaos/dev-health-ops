//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// form13916Row is one result row, every column as text.
type form13916Row map[string]string

// form13916Query runs one statement and returns its rows as text (a DateTime column with seconds, a Date column as a day).
func form13916Query(t *testing.T, conn driver.Conn, sql, id string) []form13916Row {
	t.Helper()
	ctx := context.Background()
	if id != "" {
		ctx = clickhouse.Context(ctx, clickhouse.WithQueryID(id))
	}
	rows, err := conn.Query(ctx, sql)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	names := rows.Columns()
	types := rows.ColumnTypes()
	var out []form13916Row
	for rows.Next() {
		holders := make([]any, len(names))
		for i := range holders {
			holders[i] = reflect.New(types[i].ScanType()).Interface()
		}
		if err := rows.Scan(holders...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		item := form13916Row{}
		for i, name := range names {
			value := reflect.ValueOf(holders[i]).Elem().Interface()
			if p := reflect.ValueOf(value); p.Kind() == reflect.Ptr {
				if p.IsNil() {
					item[name] = "NULL"
					continue
				}
				value = p.Elem().Interface()
			}
			switch v := value.(type) {
			case time.Time:
				if strings.Contains(types[i].DatabaseTypeName(), "DateTime") {
					item[name] = v.UTC().Format("2006-01-02 15:04:05")
				} else {
					item[name] = v.Format("2006-01-02")
				}
			default:
				item[name] = fmt.Sprint(v)
			}
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// INVARIANT (CHAOS-13916 exec leg 3): every block of FORM-13916-2 (the counted classification of every live cycle item
// whose org-view daily row is missing or zero) runs on the real schema over a fixture that holds every shape (A, B, C,
// D, counted) in two providers; the pass path gives the WANT of its block, with no row cap; each gate fires (code 395)
// when the cap is planted at 0; each org, status, day and row_view mutant gives its WANT; the pass path reads no more
// rows than the gate's work math. The text with the synthetic org prefix is pinned.
func TestForm13916Exec2(t *testing.T) {
	const (
		pinnedSwappedSHA = "b38f4d03c794180b68a071dbade69edf8d3e0a98fa5598c8a634aa1f15c26298"
		orgPrefix        = "aaaaaaaa"
	)
	ctx := context.Background()
	raw, err := os.ReadFile("testdata/form_13916_2.sql")
	if err != nil {
		t.Fatal(err)
	}
	swapped := strings.ReplaceAll(string(raw), "{ORG_PREFIX}", orgPrefix)
	sum := sha256.Sum256([]byte(swapped))
	if got := hex.EncodeToString(sum[:]); got != pinnedSwappedSHA {
		t.Fatalf("FORM text with the synthetic prefix has sha256 %s, want %s (a FORM change is a new -N file and a new pin)", got, pinnedSwappedSHA)
	}
	if strings.Contains(swapped, "{") {
		t.Fatal("a placeholder is left in the FORM text")
	}
	blocks := map[string]string{}
	var order []string
	{
		marks := regexp.MustCompile(`(?m)^-- ==== ([A-Z0-9_]+) ====$`).FindAllStringSubmatchIndex(swapped, -1)
		if len(marks) != 24 {
			t.Fatalf("FORM holds %d blocks, want 24", len(marks))
		}
		for i, m := range marks {
			end := len(swapped)
			if i+1 < len(marks) {
				end = marks[i+1][0]
			}
			name := swapped[m[2]:m[3]]
			blocks[name] = strings.TrimSpace(swapped[m[1]:end])
			order = append(order, name)
		}
	}

	scratch := scratchDatabase(t)
	conn := openDatabase(t, scratch.URI, "")
	db, _, err := chmigrate.NewConnDB(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := chmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := chmigrate.Upgrade(ctx, db, baseline, chain); err != nil {
		t.Fatalf("real chain: %v", err)
	}
	for _, table := range []string{"work_item_cycle_times", "work_item_metrics_daily"} {
		if err := conn.Exec(ctx, "SYSTEM STOP MERGES "+table); err != nil {
			t.Fatal(err)
		}
	}

	cycle := func(org, provider, id, scope, team, status, completed, dayValue, computed string) {
		t.Helper()
		completedValue := "NULL"
		if completed != "" {
			completedValue = "'" + completed + "'"
		}
		q := "INSERT INTO work_item_cycle_times (work_item_id, provider, day, work_scope_id, team_id, team_name, assignee, type, status, " +
			"created_at, started_at, completed_at, cycle_time_hours, lead_time_hours, computed_at, org_id) VALUES ('" + id + "', '" + provider + "', '" + dayValue +
			"', '" + scope + "', '" + team + "', 'T', NULL, 'task', '" + status + "', '2026-03-01 09:00:00', '2026-03-02 09:00:00', " + completedValue +
			", 24.5, 100.0, '" + computed + "', '" + org + "')"
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	daily := func(org, provider, dayValue, scope, team, view string, completed int, computed string) {
		t.Helper()
		q := "INSERT INTO work_item_metrics_daily (day, provider, work_scope_id, team_id, team_name, items_started, items_completed, " +
			"items_started_unassigned, items_completed_unassigned, wip_count_end_of_day, wip_unassigned_end_of_day, bug_completed_ratio, " +
			"story_points_completed, computed_at, org_id, row_view) VALUES ('" + dayValue + "', '" + provider + "', '" + scope + "', '" + team + "', 'T', 0, " +
			strconv.Itoa(completed) + ", 0, 0, 0, 0, 0, 0, '" + computed + "', '" + org + "', '" + view + "')"
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	const a, b = "aaaaaaaa0000", "bbbbbbbb0000"
	// jira: two A items (one day with no daily row at all; one day with a legacy and a scope row at the key and an org row at another key), one counted.
	cycle(a, "jira", "ja1", "P1", "t1", "done", "2026-09-10 10:00:00", "2026-09-10", "2026-09-10 12:00:00")
	cycle(a, "jira", "ja2", "P1", "t1", "done", "2026-09-11 10:00:00", "2026-09-11", "2026-09-11 12:00:00")
	daily(a, "jira", "2026-09-11", "P1", "t1", "", 3, "2026-09-11 13:00:00")
	daily(a, "jira", "2026-09-11", "P1", "t1", "scope", 2, "2026-09-11 13:00:00")
	cycle(a, "jira", "jc1", "P1", "t2", "done", "2026-09-11 11:00:00", "2026-09-11", "2026-09-11 12:00:00")
	daily(a, "jira", "2026-09-11", "P1", "t2", "org", 1, "2026-09-11 13:00:00")
	// jira, not live: a done item stamped on another UTC day than its row day, a done item with no completed_at, an open item.
	cycle(a, "jira", "jl1", "P1", "t6", "done", "2026-10-04 10:00:00", "2026-10-05", "2026-10-05 12:00:00")
	cycle(a, "jira", "jn1", "P1", "t6", "done", "", "2026-10-05", "2026-10-05 12:00:00")
	cycle(a, "jira", "jw1", "P1", "t6", "in_progress", "", "2026-10-05", "2026-10-05 12:00:00")
	// github: B (cycle written after the zero daily row), C (zero row written after the cycle row; the day's completions sit on another key),
	// D (a row of 1 first, then a newer row of 0), and a counted item on D's day.
	cycle(a, "github", "gb1", "P1", "t1", "done", "2026-04-30 10:00:00", "2026-04-30", "2026-10-02 12:00:00")
	daily(a, "github", "2026-04-30", "P1", "t1", "org", 0, "2026-10-01 12:00:00")
	cycle(a, "github", "gc1", "P1", "t1", "done", "2026-05-02 10:00:00", "2026-05-02", "2026-05-02 12:00:00")
	daily(a, "github", "2026-05-02", "P1", "t1", "org", 0, "2026-05-02 13:00:00")
	daily(a, "github", "2026-05-02", "P1", "t7", "org", 1, "2026-05-02 13:00:00")
	cycle(a, "github", "gd1", "P1", "t1", "done", "2026-06-03 10:00:00", "2026-06-03", "2026-06-03 12:00:00")
	daily(a, "github", "2026-06-03", "P1", "t1", "org", 1, "2026-06-03 11:00:00")
	daily(a, "github", "2026-06-03", "P1", "t1", "org", 0, "2026-06-03 13:00:00")
	cycle(a, "github", "gk1", "P1", "t2", "canceled", "2026-06-03 10:30:00", "2026-06-03", "2026-06-03 12:00:00")
	daily(a, "github", "2026-06-03", "P1", "t2", "org", 1, "2026-06-03 13:00:00")
	// Another org with an A item: the prefix filter must hide it.
	cycle(b, "jira", "jb1", "P1", "t1", "done", "2026-09-10 10:00:00", "2026-09-10", "2026-09-10 12:00:00")

	run := func(t *testing.T, name string) []form13916Row {
		t.Helper()
		return form13916Query(t, conn, blocks[name], "form13916-2-"+strings.ToLower(name))
	}
	want := func(t *testing.T, name string, rows []form13916Row, expected []form13916Row) {
		t.Helper()
		if len(rows) != len(expected) {
			t.Fatalf("%s: %d rows, want %d: %v", name, len(rows), len(expected), rows)
		}
		for i, exp := range expected {
			for k, v := range exp {
				if rows[i][k] != v {
					t.Fatalf("%s: row %d column %s = %q, want %q (row %v)", name, i, k, rows[i][k], v, rows[i])
				}
			}
		}
	}
	zero := func(t *testing.T, name string) {
		t.Helper()
		if rows := run(t, name); len(rows) != 0 {
			t.Fatalf("%s: %d rows, want 0: %v", name, len(rows), rows)
		}
	}

	t.Run("S0", func(t *testing.T) {
		rows := run(t, "S0")
		if len(rows) != 2 || rows[0]["tbl"] != "work_item_cycle_times" || rows[1]["tbl"] != "work_item_metrics_daily" {
			t.Fatalf("S0 rows: %v", rows)
		}
		for _, r := range rows {
			if r["max_rows_per_replica"] == "0" || r["max_bytes_per_replica"] == "0" || r["replicas"] == "0" {
				t.Fatalf("S0 empty table row: %v", r)
			}
		}
	})
	t.Run("P1_census", func(t *testing.T) {
		want(t, "P1", run(t, "P1"), []form13916Row{
			{"provider": "github", "live_items": "4", "counted": "1", "a_no_org_row": "0", "b_daily_older": "1", "c_never_counted": "1", "d_zeroed_after_count": "1", "org_n": "1"},
			{"provider": "jira", "live_items": "3", "counted": "1", "a_no_org_row": "2", "b_daily_older": "0", "c_never_counted": "0", "d_zeroed_after_count": "0", "org_n": "1"},
		})
	})
	t.Run("T1_per_month", func(t *testing.T) {
		want(t, "T1", run(t, "T1"), []form13916Row{
			{"provider": "github", "shape": "B_daily_older_than_cycle", "month": "2026-04-01", "items": "1", "org_n": "1"},
			{"provider": "github", "shape": "C_never_counted", "month": "2026-05-01", "items": "1"},
			{"provider": "github", "shape": "D_zeroed_after_count", "month": "2026-06-01", "items": "1"},
			{"provider": "jira", "shape": "A_no_org_row", "month": "2026-09-01", "items": "2"},
		})
	})
	t.Run("T2_per_shape", func(t *testing.T) {
		want(t, "T2", run(t, "T2"), []form13916Row{
			{"provider": "github", "shape": "B_daily_older_than_cycle", "items": "1", "group_days": "1", "first_day": "2026-04-30", "last_day": "2026-04-30", "org_n": "1"},
			{"provider": "github", "shape": "C_never_counted", "items": "1"},
			{"provider": "github", "shape": "D_zeroed_after_count", "items": "1"},
			{"provider": "jira", "shape": "A_no_org_row", "items": "2", "group_days": "2", "first_day": "2026-09-10", "last_day": "2026-09-11"},
		})
	})
	t.Run("T3_sample", func(t *testing.T) {
		want(t, "T3", run(t, "T3"), []form13916Row{
			{"provider": "github", "shape": "B_daily_older_than_cycle", "day": "2026-04-30", "org_n": "1"},
			{"provider": "github", "shape": "C_never_counted", "day": "2026-05-02"},
			{"provider": "github", "shape": "D_zeroed_after_count", "day": "2026-06-03"},
			{"provider": "jira", "shape": "A_no_org_row", "day": "2026-09-11"},
			{"provider": "jira", "shape": "A_no_org_row", "day": "2026-09-10"},
		})
	})
	t.Run("A1_class_a", func(t *testing.T) {
		want(t, "A1", run(t, "A1"), []form13916Row{{
			"provider": "jira", "month": "2026-09-01", "items": "2", "with_legacy_row_at_key": "1", "with_scope_row_at_key": "1",
			"day_has_org_rows_at_other_keys": "1", "day_has_no_org_row": "1", "cycle_first_written": "2026-09-10 12:00:00",
			"cycle_last_written": "2026-09-11 12:00:00", "cycle_write_days": "2", "org_n": "1",
		}})
	})
	t.Run("K1_day_reconciliation", func(t *testing.T) {
		want(t, "K1", run(t, "K1"), []form13916Row{
			{"provider": "github", "shape": "B_daily_older_than_cycle", "items": "1", "on_days_daily_total_ge_cycle_live": "0", "on_days_daily_total_lt_cycle_live": "1", "org_n": "1"},
			{"provider": "github", "shape": "C_never_counted", "items": "1", "on_days_daily_total_ge_cycle_live": "1", "on_days_daily_total_lt_cycle_live": "0"},
			{"provider": "github", "shape": "D_zeroed_after_count", "items": "1", "on_days_daily_total_ge_cycle_live": "0", "on_days_daily_total_lt_cycle_live": "1"},
			{"provider": "jira", "shape": "A_no_org_row", "items": "2", "on_days_daily_total_ge_cycle_live": "0", "on_days_daily_total_lt_cycle_live": "2"},
		})
	})
	t.Run("L1_stamp", func(t *testing.T) {
		want(t, "L1", run(t, "L1"), []form13916Row{
			{"provider": "github", "terminal_items": "4", "completed_null": "0", "day_mismatch": "0", "stamp_later_than_day": "0", "org_n": "1"},
			{"provider": "jira", "terminal_items": "5", "completed_null": "1", "day_mismatch": "1", "stamp_later_than_day": "0", "org_n": "1"},
		})
	})
	t.Run("mutants_zero_rows", func(t *testing.T) {
		for _, name := range order {
			if strings.HasPrefix(name, "MO_") || strings.HasPrefix(name, "MR_") || name == "MD_P1" {
				zero(t, name)
			}
		}
	})
	t.Run("MV_P1_row_view_mutant", func(t *testing.T) {
		want(t, "MV_P1", run(t, "MV_P1"), []form13916Row{
			{"provider": "github", "live_items": "4", "counted": "0", "a_no_org_row": "4", "b_daily_older": "0", "c_never_counted": "0", "d_zeroed_after_count": "0", "org_n": "1"},
			{"provider": "jira", "live_items": "3", "counted": "0", "a_no_org_row": "3", "b_daily_older": "0", "c_never_counted": "0", "d_zeroed_after_count": "0", "org_n": "1"},
		})
	})

	count := func(t *testing.T, sql string) int {
		t.Helper()
		rows := form13916Query(t, conn, sql, "")
		n, err := strconv.Atoi(rows[0]["n"])
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	var gated []string
	for _, name := range order {
		if name != "S0" {
			gated = append(gated, name)
		}
	}
	sort.Strings(gated)
	t.Run("gates_fire", func(t *testing.T) {
		for _, name := range gated {
			text := strings.Replace(blocks[name], "> 19000000", "> 0", 1)
			if text == blocks[name] {
				t.Fatalf("%s: the cap literal is not in the block", name)
			}
			rows, err := conn.Query(clickhouse.Context(ctx, clickhouse.WithQueryID("form13916-2-gate-"+strings.ToLower(name))), text)
			if err == nil {
				rows.Close()
				t.Fatalf("%s: the gate did not fire with the cap at 0", name)
			}
			var exception *clickhouse.Exception
			if !errors.As(err, &exception) || exception.Code != 395 || !strings.Contains(exception.Message, "STOP-COST-GATE") {
				t.Fatalf("%s: want code 395 STOP-COST-GATE, got %v", name, err)
			}
		}
		if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
			t.Fatal(err)
		}
		for _, name := range gated {
			id := "form13916-2-gate-" + strings.ToLower(name)
			if got := count(t, "SELECT count() AS n FROM system.query_log WHERE query_id = '"+id+"' AND type = 'ExceptionBeforeStart'"); got != 1 {
				t.Fatalf("%s: %d ExceptionBeforeStart log rows, want 1", name, got)
			}
			if read := count(t, "SELECT max(read_rows) AS n FROM system.query_log WHERE query_id = '"+id+"' AND type = 'ExceptionBeforeStart'"); read > 100000 {
				t.Fatalf("%s: the fired gate read %d rows", name, read)
			}
		}
	})
	t.Run("pass_path_work", func(t *testing.T) {
		if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
			t.Fatal(err)
		}
		cycleRows := count(t, "SELECT count() AS n FROM work_item_cycle_times")
		dailyRows := count(t, "SELECT count() AS n FROM work_item_metrics_daily")
		partRows := count(t, "SELECT count() AS n FROM system.parts")
		weights := regexp.MustCompile(`\* (\d+) \+ sumIf\(rows, ` + "`table`" + ` = 'work_item_metrics_daily'\) \* (\d+) AS w`)
		for _, name := range gated {
			m := weights.FindStringSubmatch(blocks[name])
			if m == nil {
				t.Fatalf("%s: no weights in the gate", name)
			}
			wc, _ := strconv.Atoi(m[1])
			wd, _ := strconv.Atoi(m[2])
			bound := wc*cycleRows + wd*dailyRows + 4*partRows + 100
			got := count(t, "SELECT max(read_rows) AS n FROM system.query_log WHERE query_id = 'form13916-2-"+strings.ToLower(name)+"' AND type = 'QueryFinish'")
			if got <= 0 || got > bound {
				t.Fatalf("%s: read_rows %d, want 1..%d (cycle %d x %d + daily %d x %d + parts slack)", name, got, bound, cycleRows, wc, dailyRows, wd)
			}
			t.Logf("%s: read_rows %d <= %d", name, got, bound)
		}
	})
}
