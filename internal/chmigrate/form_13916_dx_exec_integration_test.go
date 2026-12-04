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

type form13916DXRow map[string]string

func form13916DXQuery(t *testing.T, conn driver.Conn, sql, id string) []form13916DXRow {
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
	var out []form13916DXRow
	for rows.Next() {
		holders := make([]any, len(names))
		for i := range holders {
			holders[i] = reflect.New(types[i].ScanType()).Interface()
		}
		if err := rows.Scan(holders...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		item := form13916DXRow{}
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

func form13916DXWant(t *testing.T, name string, rows, expected []form13916DXRow) {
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

func form13916DXCount(t *testing.T, conn driver.Conn, sql string) int {
	t.Helper()
	rows := form13916DXQuery(t, conn, sql, "")
	n, err := strconv.Atoi(rows[0]["n"])
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// INVARIANT (CHAOS-14889 diagnostic FORM exec leg): on the shape of two partitions of one org-day run writing the same daily key (an item with
// copies in two repositories of one work scope; partition 1 writes the key with the item counted and the item's cycle row, partition 2 writes
// the key later with 0), the read finds the item by the FORM-2 live rule with no id typed, names its copies, its cycle versions, every org row
// version of its key and every org key of the day; another org and another day never show; the org mutant reads nothing; after a merge the
// counted version of the key is gone (the never-counted shape FORM-2 reads); each gate fires (code 395) with its cap at 0; the pass path reads
// no more rows than the gate's work math. The FORM text with the synthetic org prefix and day is pinned.
func TestForm13916DXExec1(t *testing.T) {
	const pinned = "c5f124db933e820330de2b915ef16a53e3fc1d7b94993acf67d4d43d4e7281f2"
	ctx := context.Background()
	raw, err := os.ReadFile("testdata/form_13916_dx_1.sql")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if got := hex.EncodeToString(sum[:]); got != pinned {
		t.Fatalf("FORM text has sha256 %s, want %s (a FORM change is a new -N file and a new pin)", got, pinned)
	}
	text := string(raw)
	blocks := map[string]string{}
	var order []string
	marks := regexp.MustCompile(`(?m)^-- ==== ([A-Z0-9_]+) ====$`).FindAllStringSubmatchIndex(text, -1)
	for i, m := range marks {
		end := len(text)
		if i+1 < len(marks) {
			end = marks[i+1][0]
		}
		name := text[m[2]:m[3]]
		blocks[name] = strings.TrimSpace(text[m[1]:end])
		order = append(order, name)
	}
	if strings.Join(order, ",") != "DX1,DX2,DX3,DX4,DXM" {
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
	for _, table := range []string{"work_item_cycle_times", "work_items", "work_item_metrics_daily"} {
		if err := conn.Exec(ctx, "SYSTEM STOP MERGES "+table); err != nil {
			t.Fatal(err)
		}
	}
	exec := func(q string) {
		t.Helper()
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	copyRow := func(org, repo, id, status, completed, synced string) {
		t.Helper()
		exec("INSERT INTO work_items (repo_id, work_item_id, provider, title, type, status, status_raw, project_key, project_id, native_team_key, project_name, " +
			"created_at, updated_at, completed_at, last_synced, org_id) VALUES (toUUID('" + repo + "'), '" + id + "', 'github', 'T', 'task', '" + status + "', '" +
			status + "', 'P', 'p1', '', 'Proj', '2026-01-10 09:00:00', '" + synced + "', '" + completed + "', '" + synced + "', '" + org + "')")
	}
	cycle := func(org, id, team, completed, dayValue, computed string) {
		t.Helper()
		exec("INSERT INTO work_item_cycle_times (work_item_id, provider, day, work_scope_id, team_id, team_name, assignee, type, status, created_at, started_at, " +
			"completed_at, cycle_time_hours, lead_time_hours, computed_at, org_id) VALUES ('" + id + "', 'github', '" + dayValue + "', 'S1', '" + team +
			"', 'T', NULL, 'task', 'done', '2026-01-10 09:00:00', '2026-01-12 09:00:00', '" + completed + "', 24.5, 100.0, '" + computed + "', '" + org + "')")
	}
	daily := func(org, dayValue, team string, completed int, computed string) {
		t.Helper()
		exec("INSERT INTO work_item_metrics_daily (day, provider, work_scope_id, team_id, team_name, items_started, items_completed, items_started_unassigned, " +
			"items_completed_unassigned, wip_count_end_of_day, wip_unassigned_end_of_day, bug_completed_ratio, story_points_completed, computed_at, org_id, row_view) " +
			"VALUES ('" + dayValue + "', 'github', 'S1', '" + team + "', 'T', 0, " + strconv.Itoa(completed) + ", 0, 0, 3, 0, 0, 0, '" + computed + "', '" + org + "', 'org')")
	}
	const a, b = "aaaaaaaa-0000-4000-8000-00000000000a", "bbbbbbbb-0000-4000-8000-00000000000b"
	const r1, r2 = "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"
	// Item I of org A: one copy in a repository of each partition, both completed on the day; R1 is the current copy.
	copyRow(a, r1, "gh-i", "done", "2026-01-20 10:00:00", "2026-01-25 10:00:00")
	copyRow(a, r2, "gh-i", "done", "2026-01-20 10:00:00", "2026-01-24 10:00:00")
	// Its cycle rows: an older compute, then partition 1 of the recompute at t1.
	cycle(a, "gh-i", "t1", "2026-01-20 10:00:00", "2026-01-20", "2026-01-21 05:00:00")
	cycle(a, "gh-i", "t1", "2026-01-20 10:00:00", "2026-01-20", "2026-01-30 10:00:00")
	// The key of I: partition 1 counts I at t1, partition 2 writes the same key with 0 at t2 > t1.
	daily(a, "2026-01-20", "t1", 1, "2026-01-30 10:00:00")
	daily(a, "2026-01-20", "t1", 0, "2026-01-30 10:00:24")
	// The day's other completion, on another key.
	daily(a, "2026-01-20", "t7", 1, "2026-01-30 09:59:55")
	// Item J of org A on another day; org B on the day: neither shows.
	copyRow(a, r1, "gh-j", "done", "2026-01-21 10:00:00", "2026-01-25 10:00:00")
	cycle(a, "gh-j", "t1", "2026-01-21 10:00:00", "2026-01-21", "2026-01-30 10:00:00")
	copyRow(b, r1, "gh-i", "done", "2026-01-20 10:00:00", "2026-01-25 11:00:00")
	cycle(b, "gh-i", "t1", "2026-01-20 10:00:00", "2026-01-20", "2026-01-30 11:00:00")
	daily(b, "2026-01-20", "t1", 1, "2026-01-30 11:00:00")

	run := func(t *testing.T, name, phase string) []form13916DXRow {
		t.Helper()
		return form13916DXQuery(t, conn, blocks[name], "form13916dx-"+phase+"-"+strings.ToLower(name))
	}
	t.Run("DX1_copies", func(t *testing.T) {
		form13916DXWant(t, "DX1", run(t, "DX1", "b"), []form13916DXRow{
			{"item_n": "1", "copies": "2", "repos": "2", "scope_tuples": "1", "copies_completed_on_day": "2", "copies_open": "0", "newest_synced": "2026-01-25 10:00:00", "oldest_synced": "2026-01-24 10:00:00"},
		})
	})
	t.Run("DX2_cycle_versions", func(t *testing.T) {
		form13916DXWant(t, "DX2", run(t, "DX2", "b"), []form13916DXRow{
			{"item_n": "1", "version_n": "1", "day": "2026-01-20", "computed_at": "2026-01-21 05:00:00", "status": "done", "completed_day": "2026-01-20", "at_newest_key": "1"},
			{"item_n": "1", "version_n": "2", "day": "2026-01-20", "computed_at": "2026-01-30 10:00:00", "status": "done", "completed_day": "2026-01-20", "at_newest_key": "1"},
		})
	})
	t.Run("DX3_key_versions", func(t *testing.T) {
		form13916DXWant(t, "DX3", run(t, "DX3", "b"), []form13916DXRow{
			{"item_n": "1", "version_n": "1", "computed_at": "2026-01-30 10:00:00", "items_completed": "1", "wip_count_end_of_day": "3", "newer_than_cycle": "1"},
			{"item_n": "1", "version_n": "2", "computed_at": "2026-01-30 10:00:24", "items_completed": "0", "wip_count_end_of_day": "3", "newer_than_cycle": "1"},
		})
	})
	t.Run("DX4_day_keys", func(t *testing.T) {
		form13916DXWant(t, "DX4", run(t, "DX4", "b"), []form13916DXRow{
			{"is_item_key": "1", "versions": "2", "newest_at": "2026-01-30 10:00:24", "newest_ic": "0", "max_ic": "1", "versions_after_cycle": "2"},
			{"is_item_key": "0", "versions": "1", "newest_at": "2026-01-30 09:59:55", "newest_ic": "1", "max_ic": "1", "versions_after_cycle": "0"},
		})
	})
	t.Run("DXM_mutant", func(t *testing.T) {
		form13916DXWant(t, "DXM", run(t, "DXM", "b"), []form13916DXRow{{"items": "0", "copies": "0", "cycle_rows": "0", "org_rows": "0"}})
	})
	names := []string{"DX1", "DX2", "DX3", "DX4", "DXM"}
	t.Run("gates_fire", func(t *testing.T) {
		for _, name := range names {
			planted := strings.Replace(blocks[name], "> 19000000", "> 0", 1)
			if planted == blocks[name] {
				t.Fatalf("%s: the cap literal is not in the block", name)
			}
			rows, err := conn.Query(clickhouse.Context(ctx, clickhouse.WithQueryID("form13916dx-gate-"+strings.ToLower(name))), planted)
			if err == nil {
				rows.Close()
				t.Fatalf("%s: the gate did not fire with the cap at 0", name)
			}
			var exception *clickhouse.Exception
			if !errors.As(err, &exception) || exception.Code != 395 || !strings.Contains(exception.Message, "STOP-COST-GATE") {
				t.Fatalf("%s: want code 395 STOP-COST-GATE, got %v", name, err)
			}
		}
		exec("SYSTEM FLUSH LOGS")
		for _, name := range names {
			id := "form13916dx-gate-" + strings.ToLower(name)
			if got := form13916DXCount(t, conn, "SELECT count() AS n FROM system.query_log WHERE query_id = '"+id+"' AND type = 'ExceptionBeforeStart'"); got != 1 {
				t.Fatalf("%s: %d ExceptionBeforeStart log rows, want 1", name, got)
			}
		}
	})
	t.Run("pass_path_work", func(t *testing.T) {
		const weights = "sumIf(rows, `table` = 'work_item_cycle_times') * 2 + sumIf(rows, `table` = 'work_items') * 1 + sumIf(rows, `table` = 'work_item_metrics_daily') * 1 AS w"
		for _, name := range names {
			if !strings.Contains(blocks[name], weights) {
				t.Fatalf("%s: the gate does not carry the weights 2 / 1 / 1", name)
			}
			form13916DXQuery(t, conn, blocks[name], "form13916dx-work-"+strings.ToLower(name))
		}
		exec("SYSTEM FLUSH LOGS")
		cycleRows := form13916DXCount(t, conn, "SELECT count() AS n FROM work_item_cycle_times")
		itemRows := form13916DXCount(t, conn, "SELECT count() AS n FROM work_items")
		dailyRows := form13916DXCount(t, conn, "SELECT count() AS n FROM work_item_metrics_daily")
		partRows := form13916DXCount(t, conn, "SELECT count() AS n FROM system.parts")
		bound := 2*cycleRows + itemRows + dailyRows + 4*partRows + 100
		for _, name := range names {
			got := form13916DXCount(t, conn, "SELECT max(read_rows) AS n FROM system.query_log WHERE query_id = 'form13916dx-work-"+strings.ToLower(name)+"' AND type = 'QueryFinish'")
			if got <= 0 || got > bound {
				t.Fatalf("%s: read_rows %d, want 1..%d", name, got, bound)
			}
			t.Logf("%s: read_rows %d <= %d", name, got, bound)
		}
	})
	t.Run("DX3_after_merge", func(t *testing.T) {
		exec("SYSTEM START MERGES work_item_metrics_daily")
		exec("OPTIMIZE TABLE work_item_metrics_daily FINAL")
		form13916DXWant(t, "DX3", run(t, "DX3", "m"), []form13916DXRow{
			{"item_n": "1", "version_n": "1", "computed_at": "2026-01-30 10:00:00", "items_completed": "1", "newer_than_cycle": "1"},
			{"item_n": "1", "version_n": "2", "computed_at": "2026-01-30 10:00:24", "items_completed": "0", "newer_than_cycle": "1"},
		})
		form13916DXWant(t, "DX4", run(t, "DX4", "m"), []form13916DXRow{
			{"is_item_key": "1", "versions": "1", "newest_at": "2026-01-30 10:00:24", "newest_ic": "0", "max_ic": "0", "versions_after_cycle": "1"},
			{"is_item_key": "0", "versions": "1", "newest_at": "2026-01-30 09:59:55", "newest_ic": "1", "max_ic": "1", "versions_after_cycle": "0"},
		})
	})
}
