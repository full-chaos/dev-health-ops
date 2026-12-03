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
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

type form13916RCRow map[string]string

func form13916RCQuery(t *testing.T, conn driver.Conn, sql, id string) []form13916RCRow {
	t.Helper()
	ctx := context.Background()
	if id != "" {
		ctx = clickhouse.Context(ctx, clickhouse.WithQueryID(id))
	}
	rows, err := conn.Query(ctx, sql)
	if err != nil {
		t.Fatalf("query %s: %v", id, err)
	}
	defer rows.Close()
	names := rows.Columns()
	types := rows.ColumnTypes()
	var out []form13916RCRow
	for rows.Next() {
		holders := make([]any, len(names))
		for i := range holders {
			holders[i] = reflect.New(types[i].ScanType()).Interface()
		}
		if err := rows.Scan(holders...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		item := form13916RCRow{}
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

// INVARIANT (CHAOS-13916 recompute FORM exec leg): every statement of the before / after read of the recompute runs on
// the real schema; the before fixture gives each WANT B arm (jira days with no org row, github arm C and arm R), a
// simulated recompute gives WANT A (every target day counted), each mutant gives its WANT in both states, each gate
// fires (code 395) with its cap at 0 (stmt0 included), and the pass path reads no more rows than the gate's work math. The FORM text
// with the synthetic org prefix and days is pinned.
func TestForm13916RCExec1(t *testing.T) {
	const pinnedSwappedSHA = "27a96c209f32516b2493512ac90a7c0c47a193b4b2d3f5fc3359d6bcb6d1134c"
	ctx := context.Background()
	raw, err := os.ReadFile("testdata/form_13916_rc_2.sql")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	sum := sha256.Sum256(raw)
	if got := hex.EncodeToString(sum[:]); got != pinnedSwappedSHA {
		t.Fatalf("FORM text has sha256 %s, want %s (a FORM change is a new -N file and a new pin)", got, pinnedSwappedSHA)
	}
	blocks := map[string]string{}
	var order []string
	{
		marks := regexp.MustCompile(`(?m)^-- ==== ([A-Z0-9_]+) ====$`).FindAllStringSubmatchIndex(text, -1)
		if len(marks) != 6 {
			t.Fatalf("FORM holds %d blocks, want 6", len(marks))
		}
		for i, m := range marks {
			end := len(text)
			if i+1 < len(marks) {
				end = marks[i+1][0]
			}
			name := text[m[2]:m[3]]
			blocks[name] = strings.TrimSpace(text[m[1]:end])
			order = append(order, name)
		}
	}
	if strings.Join(order, ",") != "S0,D1,MO,MR,MV,MD" {
		t.Fatalf("block order %v", order)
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

	cycle := func(org, provider, id, team, status, completed, dayValue, computed string) {
		t.Helper()
		completedValue := "NULL"
		if completed != "" {
			completedValue = "'" + completed + "'"
		}
		q := "INSERT INTO work_item_cycle_times (work_item_id, provider, day, work_scope_id, team_id, team_name, assignee, type, status, " +
			"created_at, started_at, completed_at, cycle_time_hours, lead_time_hours, computed_at, org_id) VALUES ('" + id + "', '" + provider + "', '" + dayValue +
			"', 'P1', '" + team + "', 'T', NULL, 'task', '" + status + "', '2026-01-01 09:00:00', '2026-01-02 09:00:00', " + completedValue +
			", 24.5, 100.0, '" + computed + "', '" + org + "')"
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	daily := func(org, provider, dayValue, team, view string, completed int, computed string) {
		t.Helper()
		q := "INSERT INTO work_item_metrics_daily (day, provider, work_scope_id, team_id, team_name, items_started, items_completed, " +
			"items_started_unassigned, items_completed_unassigned, wip_count_end_of_day, wip_unassigned_end_of_day, bug_completed_ratio, " +
			"story_points_completed, computed_at, org_id, row_view) VALUES ('" + dayValue + "', '" + provider + "', 'P1', '" + team + "', 'T', 0, " +
			strconv.Itoa(completed) + ", 0, 0, 0, 0, 0, 0, '" + computed + "', '" + org + "', '" + view + "')"
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	const a, b = "aaaaaaaa0000", "bbbbbbbb0000"

	// Before. jira 01-03: two live items, a legacy row at the key, no org row; a linear item on the same day (no target row).
	cycle(a, "jira", "ja1", "t1", "done", "2026-01-03 10:00:00", "2026-01-03", "2026-01-03 12:00:00")
	cycle(a, "jira", "ja2", "t1", "done", "2026-01-03 10:30:00", "2026-01-03", "2026-01-03 12:00:00")
	daily(a, "jira", "2026-01-03", "t1", "", 2, "2026-01-03 13:00:00")
	cycle(a, "linear", "la1", "t1", "done", "2026-01-03 10:00:00", "2026-01-03", "2026-01-03 12:00:00")
	// jira 01-05: one live item, no daily row at all.
	cycle(a, "jira", "jb1", "t1", "done", "2026-01-05 10:00:00", "2026-01-05", "2026-01-05 12:00:00")
	// jira 01-07: one live item; one item retracted by a newer row (canceled, completed_at NULL); one item stamped on another day.
	cycle(a, "jira", "jc1", "t1", "done", "2026-01-07 10:00:00", "2026-01-07", "2026-01-07 12:00:00")
	cycle(a, "jira", "jr1", "t1", "done", "2026-01-07 09:00:00", "2026-01-07", "2026-01-07 12:00:00")
	cycle(a, "jira", "jr1", "t1", "canceled", "", "2026-01-07", "2026-01-08 12:00:00")
	cycle(a, "jira", "jx1", "t1", "done", "2026-01-06 10:00:00", "2026-01-07", "2026-01-07 12:00:00")
	// jira 01-09: one live item.
	cycle(a, "jira", "jd1", "t1", "done", "2026-01-09 10:00:00", "2026-01-09", "2026-01-09 12:00:00")
	// Not a target day, and another org on a target day: neither shows.
	cycle(a, "jira", "jn1", "t1", "done", "2026-01-04 10:00:00", "2026-01-04", "2026-01-04 12:00:00")
	cycle(b, "jira", "jo1", "t1", "done", "2026-01-03 10:00:00", "2026-01-03", "2026-01-03 12:00:00")
	daily(b, "jira", "2026-01-03", "t1", "org", 5, "2026-01-03 13:00:00")
	// github 01-20 (arm C): zero row at the item's key written after the cycle row; the day's completion sits on key t7.
	cycle(a, "github", "gc1", "t1", "done", "2026-01-20 10:00:00", "2026-01-20", "2026-01-20 12:00:00")
	daily(a, "github", "2026-01-20", "t1", "org", 0, "2026-01-20 13:00:00")
	daily(a, "github", "2026-01-20", "t7", "org", 1, "2026-01-20 13:00:00")
	// github 01-27 (arm R + B + D + counted): gr2 retracted by a newer row; gb2 cycle written after its zero row; gd2 a 1 then a newer 0.
	cycle(a, "github", "gk2", "t2", "canceled", "2026-01-27 10:00:00", "2026-01-27", "2026-01-27 12:00:00")
	daily(a, "github", "2026-01-27", "t2", "org", 1, "2026-01-27 13:00:00")
	cycle(a, "github", "gb2", "t1", "done", "2026-01-27 10:30:00", "2026-01-27", "2026-01-28 12:00:00")
	daily(a, "github", "2026-01-27", "t1", "org", 0, "2026-01-27 13:00:00")
	cycle(a, "github", "gd2", "t3", "done", "2026-01-27 11:00:00", "2026-01-27", "2026-01-27 12:00:00")
	daily(a, "github", "2026-01-27", "t3", "org", 1, "2026-01-27 11:30:00")
	daily(a, "github", "2026-01-27", "t3", "org", 0, "2026-01-27 13:00:00")
	cycle(a, "github", "gr2", "t4", "done", "2026-01-27 09:00:00", "2026-01-27", "2026-01-27 12:00:00")
	cycle(a, "github", "gr2", "t4", "canceled", "", "2026-01-27", "2026-01-28 13:00:00")

	run := func(t *testing.T, name, phase string) []form13916RCRow {
		t.Helper()
		return form13916RCQuery(t, conn, blocks[name], "form13916rc-"+phase+"-"+strings.ToLower(name))
	}
	want := func(t *testing.T, name string, rows []form13916RCRow, expected []form13916RCRow) {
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
	keys := []form13916RCRow{
		{"provider": "github", "day": "2026-01-20"}, {"provider": "github", "day": "2026-01-27"},
		{"provider": "jira", "day": "2026-01-03"}, {"provider": "jira", "day": "2026-01-05"},
		{"provider": "jira", "day": "2026-01-07"}, {"provider": "jira", "day": "2026-01-09"},
	}
	with := func(cols form13916RCRow, perRow []form13916RCRow) []form13916RCRow {
		out := make([]form13916RCRow, len(keys))
		for i, k := range keys {
			row := form13916RCRow{}
			for c, v := range k {
				row[c] = v
			}
			for c, v := range cols {
				row[c] = v
			}
			if perRow != nil {
				for c, v := range perRow[i] {
					row[c] = v
				}
			}
			out[i] = row
		}
		return out
	}
	mutants := func(t *testing.T, phase string, d1 []form13916RCRow) {
		t.Helper()
		want(t, "MO", run(t, "MO", phase), with(form13916RCRow{"live_items": "0", "live_items_f2": "0", "org_keys": "0", "org_n": "0"}, nil))
		perKeys := make([]form13916RCRow, len(d1))
		perLive := make([]form13916RCRow, len(d1))
		for i, r := range d1 {
			perKeys[i] = form13916RCRow{"org_keys": r["org_keys"]}
			perLive[i] = form13916RCRow{"live_items": r["live_items"], "a_no_org_row": r["live_items"]}
		}
		want(t, "MR", run(t, "MR", phase), with(form13916RCRow{"live_items": "0", "live_items_f2": "0", "org_n": "1"}, perKeys))
		want(t, "MV", run(t, "MV", phase), with(form13916RCRow{"org_keys": "0", "org_completed_total": "0", "counted": "0", "org_n": "1"}, perLive))
		want(t, "MD", run(t, "MD", phase), with(form13916RCRow{"live_items": "0", "live_items_f2": "0", "org_keys": "0", "org_n": "1"}, nil))
	}

	t.Run("S0", func(t *testing.T) {
		rows := run(t, "S0", "b")
		if len(rows) != 2 || rows[0]["tbl"] != "work_item_cycle_times" || rows[1]["tbl"] != "work_item_metrics_daily" {
			t.Fatalf("S0 rows: %v", rows)
		}
		for _, r := range rows {
			if r["max_rows_per_replica"] == "0" || r["max_bytes_per_replica"] == "0" || r["replicas"] == "0" {
				t.Fatalf("S0 empty table row: %v", r)
			}
		}
	})
	before := []form13916RCRow{
		{"live_items": "1", "live_items_f2": "1", "counted": "0", "a_no_org_row": "0", "b_daily_older": "0", "c_never_counted": "1", "d_zeroed_after_count": "0",
			"not_counted": "1", "org_keys": "2", "org_completed_total": "1", "k1": "ge", "day_ok": "0", "org_newest_at": "2026-01-20 13:00:00", "cycle_newest_at": "2026-01-20 12:00:00"},
		{"live_items": "3", "live_items_f2": "4", "counted": "1", "a_no_org_row": "0", "b_daily_older": "1", "c_never_counted": "0", "d_zeroed_after_count": "1",
			"not_counted": "2", "org_keys": "3", "org_completed_total": "1", "k1": "lt", "day_ok": "0", "org_newest_at": "2026-01-27 13:00:00", "cycle_newest_at": "2026-01-28 12:00:00"},
		{"live_items": "2", "live_items_f2": "2", "counted": "0", "a_no_org_row": "2", "not_counted": "2", "org_keys": "0", "org_completed_total": "0", "k1": "lt", "day_ok": "0",
			"org_newest_at": "1970-01-01 00:00:00", "cycle_newest_at": "2026-01-03 12:00:00"},
		{"live_items": "1", "live_items_f2": "1", "counted": "0", "a_no_org_row": "1", "not_counted": "1", "org_keys": "0", "org_completed_total": "0", "k1": "lt", "day_ok": "0"},
		{"live_items": "1", "live_items_f2": "2", "counted": "0", "a_no_org_row": "1", "not_counted": "1", "org_keys": "0", "org_completed_total": "0", "k1": "lt", "day_ok": "0"},
		{"live_items": "1", "live_items_f2": "1", "counted": "0", "a_no_org_row": "1", "not_counted": "1", "org_keys": "0", "org_completed_total": "0", "k1": "lt", "day_ok": "0"},
	}
	t.Run("B_D1_before", func(t *testing.T) {
		want(t, "D1", run(t, "D1", "b"), with(form13916RCRow{"org_n": "1"}, before))
	})
	t.Run("B_mutants", func(t *testing.T) {
		mutants(t, "b", run(t, "D1", "b2"))
	})

	// The recompute: newer org rows at the item keys, cycle rows rewritten under the daily key (the fixed writer).
	const rc = "2026-01-30 10:00:00"
	for _, it := range [][3]string{{"ja1", "10:00:00", "2026-01-03"}, {"ja2", "10:30:00", "2026-01-03"}, {"jb1", "10:00:00", "2026-01-05"},
		{"jc1", "10:00:00", "2026-01-07"}, {"jd1", "10:00:00", "2026-01-09"}} {
		cycle(a, "jira", it[0], "t1", "done", it[2]+" "+it[1], it[2], rc)
	}
	daily(a, "jira", "2026-01-03", "t1", "org", 2, rc)
	daily(a, "jira", "2026-01-05", "t1", "org", 1, rc)
	daily(a, "jira", "2026-01-07", "t1", "org", 1, rc)
	daily(a, "jira", "2026-01-09", "t1", "org", 1, rc)
	cycle(a, "github", "gc1", "t7", "done", "2026-01-20 10:00:00", "2026-01-20", rc)
	daily(a, "github", "2026-01-20", "t7", "org", 1, rc)
	daily(a, "github", "2026-01-20", "t1", "org", 0, rc)
	cycle(a, "github", "gk2", "t2", "canceled", "2026-01-27 10:00:00", "2026-01-27", rc)
	cycle(a, "github", "gb2", "t1", "done", "2026-01-27 10:30:00", "2026-01-27", rc)
	cycle(a, "github", "gd2", "t3", "done", "2026-01-27 11:00:00", "2026-01-27", rc)
	daily(a, "github", "2026-01-27", "t1", "org", 1, rc)
	daily(a, "github", "2026-01-27", "t2", "org", 1, rc)
	daily(a, "github", "2026-01-27", "t3", "org", 1, rc)

	after := []form13916RCRow{
		{"live_items": "1", "live_items_f2": "1", "counted": "1", "not_counted": "0", "org_keys": "2", "org_completed_total": "1"},
		{"live_items": "3", "live_items_f2": "4", "counted": "3", "b_daily_older": "0", "d_zeroed_after_count": "0", "not_counted": "0", "org_keys": "3", "org_completed_total": "3"},
		{"live_items": "2", "live_items_f2": "2", "counted": "2", "a_no_org_row": "0", "not_counted": "0", "org_keys": "1", "org_completed_total": "2"},
		{"live_items": "1", "live_items_f2": "1", "counted": "1", "a_no_org_row": "0", "not_counted": "0", "org_keys": "1", "org_completed_total": "1"},
		{"live_items": "1", "live_items_f2": "2", "counted": "1", "a_no_org_row": "0", "not_counted": "0", "org_keys": "1", "org_completed_total": "1"},
		{"live_items": "1", "live_items_f2": "1", "counted": "1", "a_no_org_row": "0", "not_counted": "0", "org_keys": "1", "org_completed_total": "1"},
	}
	t.Run("A_D1_after", func(t *testing.T) {
		want(t, "D1", run(t, "D1", "a"), with(form13916RCRow{"k1": "ge", "day_ok": "1", "org_n": "1", "org_newest_at": rc, "cycle_newest_at": rc}, after))
	})
	t.Run("A_mutants", func(t *testing.T) {
		mutants(t, "a", run(t, "D1", "a2"))
	})

	count := func(t *testing.T, sql string) int {
		t.Helper()
		rows := form13916RCQuery(t, conn, sql, "")
		n, err := strconv.Atoi(rows[0]["n"])
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	gated := []string{"S0", "D1", "MO", "MR", "MV", "MD"}
	t.Run("gates_fire", func(t *testing.T) {
		for _, name := range gated {
			planted := strings.Replace(blocks[name], "> 19000000", "> 0", 1)
			if planted == blocks[name] {
				t.Fatalf("%s: the cap literal is not in the block", name)
			}
			rows, err := conn.Query(clickhouse.Context(ctx, clickhouse.WithQueryID("form13916rc-gate-"+strings.ToLower(name))), planted)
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
			id := "form13916rc-gate-" + strings.ToLower(name)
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
		for _, name := range gated[1:] {
			m := weights.FindStringSubmatch(blocks[name])
			if m == nil {
				t.Fatalf("%s: no weights in the gate", name)
			}
			wc, _ := strconv.Atoi(m[1])
			wd, _ := strconv.Atoi(m[2])
			if wc != 1 || wd != 3 {
				t.Fatalf("%s: gate weights %d / %d, want 1 / 3", name, wc, wd)
			}
			bound := wc*cycleRows + wd*dailyRows + 4*partRows + 100
			got := count(t, "SELECT max(read_rows) AS n FROM system.query_log WHERE query_id = 'form13916rc-a-"+strings.ToLower(name)+"' AND type = 'QueryFinish'")
			if got <= 0 || got > bound {
				t.Fatalf("%s: read_rows %d, want 1..%d (cycle %d x %d + daily %d x %d + parts slack)", name, got, bound, cycleRows, wc, dailyRows, wd)
			}
			t.Logf("%s: read_rows %d <= %d", name, got, bound)
		}
	})
}
