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
	"strconv"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// INVARIANT (CHAOS-13916 exec leg): every block of the read-only classification FORM runs on the real schema; the
// pass path gives the WANT of its block; each gate fires (code 395, STOP-COST-GATE, before any data is read) when the
// cap is planted at 0; each rule or org mutant gives 0; the pass path reads no more rows than the gate's work math.
// The FORM text is testdata/form_13916_1.sql (placeholders only); the text with the synthetic org prefix is pinned.
func TestForm13916Exec(t *testing.T) {
	const (
		pinnedSwappedSHA = "b59d41cbb2c79a403005e622d883b59c3f1aa4b07d8556c4254d9dcd998e34d6"
		orgPrefix        = "aaaaaaaa"
		day              = "2026-10-05"
	)
	ctx := context.Background()
	raw, err := os.ReadFile("testdata/form_13916_1.sql")
	if err != nil {
		t.Fatal(err)
	}
	swapped := strings.ReplaceAll(string(raw), "{ORG_PREFIX}", orgPrefix)
	sum := sha256.Sum256([]byte(swapped))
	if got := hex.EncodeToString(sum[:]); got != pinnedSwappedSHA {
		t.Fatalf("FORM text with the synthetic prefix has sha256 %s, want %s (a FORM change is a new -N file and a new pin)", got, pinnedSwappedSHA)
	}
	blockMarker := regexp.MustCompile(`(?m)^-- ==== ([A-Z0-9]+) ====$`)
	blocks := map[string]string{}
	{
		marks := blockMarker.FindAllStringSubmatchIndex(swapped, -1)
		if len(marks) != 13 {
			t.Fatalf("FORM holds %d blocks, want 13", len(marks))
		}
		for i, m := range marks {
			end := len(swapped)
			if i+1 < len(marks) {
				end = marks[i+1][0]
			}
			blocks[swapped[m[2]:m[3]]] = strings.TrimSpace(swapped[m[1]:end])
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
	// Merges would collapse the planted versions of one key; the FORM reads by argMax and must not depend on them.
	for _, table := range []string{"work_item_cycle_times", "work_item_metrics_daily"} {
		if err := conn.Exec(ctx, "SYSTEM STOP MERGES "+table); err != nil {
			t.Fatal(err)
		}
	}

	cycle := func(org, id, scope, team, status, completed, dayValue, computed string) {
		t.Helper()
		completedValue := "NULL"
		if completed != "" {
			completedValue = "'" + completed + "'"
		}
		q := "INSERT INTO work_item_cycle_times (work_item_id, provider, day, work_scope_id, team_id, team_name, assignee, type, status, " +
			"created_at, started_at, completed_at, cycle_time_hours, lead_time_hours, computed_at, org_id) VALUES ('" + id + "', 'jira', '" + dayValue +
			"', '" + scope + "', '" + team + "', 'T', NULL, 'task', '" + status + "', '2026-10-01 09:00:00', '2026-10-02 09:00:00', " + completedValue +
			", 24.5, 100.0, '" + computed + "', '" + org + "')"
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	daily := func(org, dayValue, scope, team, view string, completed int, computed string) {
		t.Helper()
		q := "INSERT INTO work_item_metrics_daily (day, provider, work_scope_id, team_id, team_name, items_started, items_completed, " +
			"items_started_unassigned, items_completed_unassigned, wip_count_end_of_day, wip_unassigned_end_of_day, bug_completed_ratio, " +
			"story_points_completed, computed_at, org_id, row_view) VALUES ('" + dayValue + "', 'jira', '" + scope + "', '" + team + "', 'T', 0, " +
			strconv.Itoa(completed) + ", 0, 0, 0, 0, 0, 0, '" + computed + "', '" + org + "', '" + view + "')"
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	const a, b, c = "aaaaaaaa0000", "bbbbbbbb0000", "cccccccc0000"
	// Item x1: two cycle versions (the team moved), its group-day has an org row of 1 then a newer org row of 0,
	// plus a legacy and a scope row that must not count.
	cycle(a, "x1", "P1", "t0", "done", "2026-10-05 10:00:00", day, "2026-10-05 11:00:00")
	cycle(a, "x1", "P1", "t1", "done", "2026-10-05 10:00:00", day, "2026-10-05 12:00:00")
	daily(a, day, "P1", "t1", "org", 1, "2026-10-05 11:00:00")
	daily(a, day, "P1", "t1", "org", 0, "2026-10-05 13:00:00")
	daily(a, day, "P1", "t1", "", 7, "2026-10-05 13:30:00")
	daily(a, day, "P1", "t1", "scope", 5, "2026-10-05 13:30:00")
	// Item y1: counted. Key t3: a daily completion with no cycle item (surplus). Item z1: counted on another day.
	cycle(a, "y1", "P1", "t2", "done", "2026-10-05 11:00:00", day, "2026-10-05 12:00:00")
	daily(a, day, "P1", "t2", "org", 1, "2026-10-05 13:00:00")
	daily(a, day, "P1", "t3", "org", 1, "2026-10-05 13:00:00")
	cycle(a, "z1", "P1", "t9", "done", "2026-10-06 11:00:00", "2026-10-06", "2026-10-06 12:00:00")
	daily(a, "2026-10-06", "P1", "t9", "org", 1, "2026-10-06 13:00:00")
	// Not live: an open item, and a done item whose completed_at is another UTC day than its row day.
	cycle(a, "w1", "P1", "t5", "in_progress", "", day, "2026-10-05 12:00:00")
	cycle(a, "l1", "P1", "t6", "done", "2026-10-04 10:00:00", day, "2026-10-05 12:00:00")
	// Another org with the same shape as x1 (the prefix filter must hide it), and a third org with a live item and no daily row.
	cycle(b, "q1", "P1", "t1", "done", "2026-10-05 10:00:00", day, "2026-10-05 12:00:00")
	daily(b, day, "P1", "t1", "org", 0, "2026-10-05 13:00:00")
	cycle(c, "v1", "P2", "t1", "done", "2026-10-05 10:00:00", day, "2026-10-05 12:00:00")

	fill := func(t *testing.T, text string, params map[string]string) string {
		for k, v := range params {
			text = strings.ReplaceAll(text, "{"+k+"}", v)
		}
		if strings.Contains(text, "{") {
			t.Fatalf("a placeholder is left in the block: %.200s", text)
		}
		return text
	}
	type row map[string]string
	query := func(t *testing.T, sql string, id string) []row {
		t.Helper()
		qctx := ctx
		if id != "" {
			qctx = clickhouse.Context(ctx, clickhouse.WithQueryID(id))
		}
		rows, err := conn.Query(qctx, sql)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		defer rows.Close()
		names := rows.Columns()
		types := rows.ColumnTypes()
		var out []row
		for rows.Next() {
			holders := make([]any, len(names))
			for i := range holders {
				holders[i] = reflect.New(types[i].ScanType()).Interface()
			}
			if err := rows.Scan(holders...); err != nil {
				t.Fatalf("scan: %v", err)
			}
			item := row{}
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
					if strings.HasPrefix(types[i].DatabaseTypeName(), "DateTime") {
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
	one := func(t *testing.T, rows []row, want map[string]string, label string) {
		t.Helper()
		if len(rows) != 1 {
			t.Fatalf("%s: %d rows, want 1: %v", label, len(rows), rows)
		}
		for k, v := range want {
			if rows[0][k] != v {
				t.Fatalf("%s: column %s = %q, want %q (row %v)", label, k, rows[0][k], v, rows[0])
			}
		}
	}
	run := func(t *testing.T, name string, params map[string]string) []row {
		return query(t, fill(t, blocks[name], params), "form13916-"+strings.ToLower(name))
	}

	t.Run("S0", func(t *testing.T) {
		rows := run(t, "S0", nil)
		if len(rows) != 2 || rows[0]["tbl"] != "work_item_cycle_times" || rows[1]["tbl"] != "work_item_metrics_daily" {
			t.Fatalf("S0 rows: %v", rows)
		}
		for _, r := range rows {
			if r["max_rows_per_replica"] == "0" || r["max_bytes_per_replica"] == "0" || r["replicas"] == "0" {
				t.Fatalf("S0 empty table row: %v", r)
			}
		}
	})
	t.Run("C3_org_mutant", func(t *testing.T) {
		one(t, run(t, "C3", nil), map[string]string{"live_cycle_items": "0", "daily_nonzero": "0", "daily_zero_row": "0", "no_daily_row": "0", "org_n": "0"}, "C3 (org zzzzzzzz)")
	})
	var s1 row
	t.Run("S1", func(t *testing.T) {
		rows := run(t, "S1", nil)
		one(t, rows, map[string]string{
			"provider": "jira", "day": day, "daily_org_rows": "2", "daily_newest_completed": "0", "daily_max_completed": "1",
			"cycle_newer_than_daily": "0", "org_n": "1", "status": "done", "completed_day": day,
			"cycle_computed_at": "2026-10-05 12:00:00", "daily_newest_at": "2026-10-05 13:00:00",
		}, "S1")
		s1 = rows[0]
	})
	if s1 == nil {
		t.Fatal("S1 gave no row; later blocks need its params")
	}
	params := map[string]string{"PROVIDER": s1["provider"], "DAY": s1["day"], "ITEM8": s1["item8"], "SCOPE8": s1["scope8"], "TEAM8": s1["team8"]}
	t.Run("S1_no_daily_row_arm", func(t *testing.T) {
		text := strings.ReplaceAll(fill(t, blocks["S1"], nil), orgPrefix, "cccccccc")
		one(t, query(t, text, ""), map[string]string{"daily_org_rows": "0", "daily_newest_completed": "0", "org_n": "0"}, "S1 on the org with a live item and no daily row")
	})
	t.Run("C1_positive_control", func(t *testing.T) {
		one(t, run(t, "C1", nil), map[string]string{"live_cycle_items": "3", "daily_nonzero": "2", "daily_zero_row": "1", "no_daily_row": "0", "org_n": "1"}, "C1")
	})
	t.Run("C2_row_view_mutant", func(t *testing.T) {
		one(t, run(t, "C2", nil), map[string]string{"live_cycle_items": "3", "daily_nonzero": "0", "daily_zero_row": "0", "no_daily_row": "3", "org_n": "1"}, "C2")
	})
	t.Run("C4_status_mutant", func(t *testing.T) {
		one(t, run(t, "C4", nil), map[string]string{"live_cycle_items": "0", "org_n": "1"}, "C4")
	})
	t.Run("C5_day_mutant", func(t *testing.T) {
		one(t, run(t, "C5", nil), map[string]string{"live_cycle_items": "0", "org_n": "1"}, "C5")
	})
	t.Run("S2", func(t *testing.T) {
		rows := run(t, "S2", params)
		if len(rows) != 2 {
			t.Fatalf("S2: %d rows, want the two planted versions: %v", len(rows), rows)
		}
		if rows[0]["computed_at"] != "2026-10-05 12:00:00" || rows[0]["status"] != "done" || rows[0]["completed_day"] != day ||
			rows[0]["stamp_matches_day"] != "1" || rows[0]["versions_shown"] != "2" || rows[0]["org_n"] != "1" {
			t.Fatalf("S2 newest row: %v", rows[0])
		}
		if rows[0]["team8"] == rows[1]["team8"] || rows[0]["scope8"] != rows[1]["scope8"] {
			t.Fatalf("S2 versions must differ in team only: %v", rows)
		}
	})
	t.Run("C6_item_mutant", func(t *testing.T) {
		if rows := run(t, "C6", params); len(rows) != 0 {
			t.Fatalf("C6: %d rows, want 0: %v", len(rows), rows)
		}
	})
	t.Run("S3", func(t *testing.T) {
		rows := run(t, "S3", params)
		if len(rows) != 3 || rows[0]["row_view"] != "" || rows[1]["row_view"] != "org" || rows[2]["row_view"] != "scope" {
			t.Fatalf("S3 wants the legacy, org and scope views: %v", rows)
		}
		org := rows[1]
		for k, v := range map[string]string{
			"versions": "2", "newest_completed": "0", "max_completed": "1", "distinct_completed": "2",
			"newest_at": "2026-10-05 13:00:00", "cycle_newest_at": "2026-10-05 12:00:00", "org_n": "1",
		} {
			if org[k] != v {
				t.Fatalf("S3 org row column %s = %q, want %q (%v)", k, org[k], v, org)
			}
		}
	})
	t.Run("C7_key_mutant", func(t *testing.T) {
		if rows := run(t, "C7", params); len(rows) != 0 {
			t.Fatalf("C7: %d rows, want 0: %v", len(rows), rows)
		}
	})
	t.Run("S4", func(t *testing.T) {
		rows := run(t, "S4", params)
		if len(rows) != 2 {
			t.Fatalf("S4: %d rows, want the item key and the surplus key: %v", len(rows), rows)
		}
		if rows[0]["is_item_key"] != "1" || rows[0]["cycle_live"] != "1" || rows[0]["daily_newest"] != "0" || rows[0]["org_n"] != "1" {
			t.Fatalf("S4 item key row: %v", rows[0])
		}
		if rows[1]["is_item_key"] != "0" || rows[1]["cycle_live"] != "0" || rows[1]["daily_newest"] != "1" {
			t.Fatalf("S4 surplus row: %v", rows[1])
		}
		for _, r := range rows {
			if r["total_cycle_live"] != "2" || r["total_daily"] != "2" {
				t.Fatalf("S4 totals: %v", r)
			}
		}
	})
	t.Run("C8_day_mutant", func(t *testing.T) {
		if rows := run(t, "C8", params); len(rows) != 0 {
			t.Fatalf("C8: %d rows, want 0: %v", len(rows), rows)
		}
	})

	count := func(t *testing.T, sql string) int {
		t.Helper()
		rows := query(t, sql, "")
		n, err := strconv.Atoi(rows[0]["n"])
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	t.Run("gates_fire", func(t *testing.T) {
		for _, name := range []string{"C3", "S1", "C1", "C2", "C4", "C5", "S2", "C6", "S3", "C7", "S4", "C8"} {
			text := strings.Replace(fill(t, blocks[name], params), "> 19000000", "> 0", 1)
			if text == fill(t, blocks[name], params) {
				t.Fatalf("%s: the cap literal is not in the block", name)
			}
			rows, err := conn.Query(clickhouse.Context(ctx, clickhouse.WithQueryID("form13916-gate-"+strings.ToLower(name))), text)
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
		for _, name := range []string{"c3", "s1", "c1", "c2", "c4", "c5", "s2", "c6", "s3", "c7", "s4", "c8"} {
			got := count(t, "SELECT count() AS n FROM system.query_log WHERE query_id = 'form13916-gate-"+name+"' AND type = 'ExceptionBeforeStart'")
			if got != 1 {
				t.Fatalf("%s: %d ExceptionBeforeStart log rows, want 1 (the gate must stop before any data is read)", name, got)
			}
			if read := count(t, "SELECT max(read_rows) AS n FROM system.query_log WHERE query_id = 'form13916-gate-"+name+"' AND type = 'ExceptionBeforeStart'"); read > 100000 {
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
		for _, name := range []string{"S1", "C1", "C2", "C3", "C4", "C5", "S2", "C6", "S3", "C7", "S4", "C8"} {
			m := weights.FindStringSubmatch(blocks[name])
			if m == nil {
				t.Fatalf("%s: no weights in the gate", name)
			}
			wc, _ := strconv.Atoi(m[1])
			wd, _ := strconv.Atoi(m[2])
			bound := wc*cycleRows + wd*dailyRows + 4*partRows + 100
			got := count(t, "SELECT max(read_rows) AS n FROM system.query_log WHERE query_id = 'form13916-"+strings.ToLower(name)+"' AND type = 'QueryFinish'")
			if got <= 0 || got > bound {
				t.Fatalf("%s: read_rows %d, want 1..%d (cycle %d x %d + daily %d x %d + parts slack)", name, got, bound, cycleRows, wc, dailyRows, wd)
			}
			t.Logf("%s: read_rows %d <= %d (cycle %d x %d, daily %d x %d)", name, got, bound, cycleRows, wc, dailyRows, wd)
		}
	})
}
