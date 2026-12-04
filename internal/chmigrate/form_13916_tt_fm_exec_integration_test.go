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

type form13916ExecRow map[string]string

func form13916ExecQuery(t *testing.T, conn driver.Conn, sql, id string) []form13916ExecRow {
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
	var out []form13916ExecRow
	for rows.Next() {
		holders := make([]any, len(names))
		for i := range holders {
			holders[i] = reflect.New(types[i].ScanType()).Interface()
		}
		if err := rows.Scan(holders...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		item := form13916ExecRow{}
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

// form13916ExecBlocks reads a FORM testdata file, checks its pinned sha256 and splits it into its named blocks.
func form13916ExecBlocks(t *testing.T, path, pinned, order string) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if got := hex.EncodeToString(sum[:]); got != pinned {
		t.Fatalf("%s has sha256 %s, want %s (a FORM change is a new -N file and a new pin)", path, got, pinned)
	}
	text := string(raw)
	blocks := map[string]string{}
	var names []string
	marks := regexp.MustCompile(`(?m)^-- ==== ([A-Z0-9_]+) ====$`).FindAllStringSubmatchIndex(text, -1)
	for i, m := range marks {
		end := len(text)
		if i+1 < len(marks) {
			end = marks[i+1][0]
		}
		name := text[m[2]:m[3]]
		blocks[name] = strings.TrimSpace(text[m[1]:end])
		names = append(names, name)
	}
	if strings.Join(names, ",") != order {
		t.Fatalf("%s blocks %v, want %s", path, names, order)
	}
	return blocks
}

// form13916ExecSetup migrates a scratch database through the real chain and stops the merges of the fixture tables.
func form13916ExecSetup(t *testing.T, tables ...string) driver.Conn {
	t.Helper()
	ctx := context.Background()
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
	for _, table := range tables {
		if err := conn.Exec(ctx, "SYSTEM STOP MERGES "+table); err != nil {
			t.Fatal(err)
		}
	}
	return conn
}

func form13916ExecWant(t *testing.T, name string, rows, expected []form13916ExecRow) {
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

func form13916ExecCount(t *testing.T, conn driver.Conn, sql string) int {
	t.Helper()
	rows := form13916ExecQuery(t, conn, sql, "")
	n, err := strconv.Atoi(rows[0]["n"])
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// form13916ExecGatesFire runs every block with its cap literal at 0: each must end in code 395 STOP-COST-GATE before it starts.
func form13916ExecGatesFire(t *testing.T, conn driver.Conn, blocks map[string]string, names []string, prefix string) {
	t.Helper()
	ctx := context.Background()
	for _, name := range names {
		planted := strings.Replace(blocks[name], "> 19000000", "> 0", 1)
		if planted == blocks[name] {
			t.Fatalf("%s: the cap literal is not in the block", name)
		}
		rows, err := conn.Query(clickhouse.Context(ctx, clickhouse.WithQueryID(prefix+"-gate-"+strings.ToLower(name))), planted)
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
	for _, name := range names {
		id := prefix + "-gate-" + strings.ToLower(name)
		if got := form13916ExecCount(t, conn, "SELECT count() AS n FROM system.query_log WHERE query_id = '"+id+"' AND type = 'ExceptionBeforeStart'"); got != 1 {
			t.Fatalf("%s: %d ExceptionBeforeStart log rows, want 1", name, got)
		}
		if read := form13916ExecCount(t, conn, "SELECT max(read_rows) AS n FROM system.query_log WHERE query_id = '"+id+"' AND type = 'ExceptionBeforeStart'"); read > 100000 {
			t.Fatalf("%s: the fired gate read %d rows", name, read)
		}
	}
}

// form13916ExecPassPathWork runs every block once more and checks that it read no more rows than the gate's work math:
// weight x the rows of the table, plus the part rows the gate and the body read.
func form13916ExecPassPathWork(t *testing.T, conn driver.Conn, blocks map[string]string, names []string, prefix, table string, weight int) {
	t.Helper()
	ctx := context.Background()
	gateWeight := regexp.MustCompile(`sum\(rows\)(?: \* (\d+))? AS w`)
	for _, name := range names {
		m := gateWeight.FindStringSubmatch(blocks[name])
		if m == nil {
			t.Fatalf("%s: no weight in the gate", name)
		}
		got := 1
		if m[1] != "" {
			got, _ = strconv.Atoi(m[1])
		}
		if got != weight {
			t.Fatalf("%s: gate weight %d, want %d", name, got, weight)
		}
		form13916ExecQuery(t, conn, blocks[name], prefix+"-work-"+strings.ToLower(name))
	}
	if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatal(err)
	}
	tableRows := form13916ExecCount(t, conn, "SELECT count() AS n FROM "+table)
	partRows := form13916ExecCount(t, conn, "SELECT count() AS n FROM system.parts")
	bound := weight*tableRows + 4*partRows + 100
	for _, name := range names {
		id := prefix + "-work-" + strings.ToLower(name)
		got := form13916ExecCount(t, conn, "SELECT max(read_rows) AS n FROM system.query_log WHERE query_id = '"+id+"' AND type = 'QueryFinish'")
		if got <= 0 || got > bound {
			t.Fatalf("%s: read_rows %d, want 1..%d (%s %d x %d + parts slack)", name, got, bound, table, tableRows, weight)
		}
		t.Logf("%s: read_rows %d <= %d", name, got, bound)
	}
}

// INVARIANT (CHAOS-13916 testops read FORM exec leg): the before / after read of testops_test_metrics_daily runs on the real
// schema; per target day it counts every stored row of the org (two versions of one key, a retraction row), the repositories,
// the retraction rows and the newest computed_at, a day with no row reads 0 / 1970-01-01 00:00:00, another org and another day
// never count, the org mutant reads nothing, a new version or a retraction row moves the read (the after WANT bites), a merge
// of two versions lowers rows_raw only, each gate fires (code 395) with its cap at 0, and the pass path reads no more rows than
// the gate's work math. The FORM text with the synthetic org prefix and days is pinned.
func TestForm13916TTExec1(t *testing.T) {
	const table = "testops_test_metrics_daily"
	blocks := form13916ExecBlocks(t, "testdata/form_13916_tt_1.sql", "a0dd7f106a26d7ea2a490741066639bee14043f634b40605558b66bb471faf03", "TS0,TD1,TMO")
	conn := form13916ExecSetup(t, table)
	ctx := context.Background()
	insert := func(org, repo, day string, retracted int, computed string) {
		t.Helper()
		q := "INSERT INTO " + table + " (org_id, repo_id, day, total_cases, retracted, computed_at) VALUES ('" + org + "', toUUID('" + repo + "'), '" +
			day + "', 5, " + strconv.Itoa(retracted) + ", '" + computed + "')"
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	const a, b = "aaaaaaaa-0000-4000-8000-00000000000a", "bbbbbbbb-0000-4000-8000-00000000000b"
	const r1, r2, r3 = "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000003"
	insert(a, r1, "2026-01-03", 0, "2026-01-03 10:00:00")
	insert(a, r1, "2026-01-03", 0, "2026-01-03 11:00:00")
	insert(a, r2, "2026-01-03", 0, "2026-01-03 10:30:00")
	insert(a, r1, "2026-01-05", 0, "2026-01-05 10:00:00")
	insert(a, r1, "2026-01-05", 1, "2026-01-06 09:00:00")
	insert(a, r1, "2026-01-07", 0, "2026-01-07 10:00:00")
	insert(a, r3, "2026-01-20", 0, "2026-01-20 10:00:00")
	insert(a, r1, "2026-01-27", 0, "2026-01-27 10:00:00")
	insert(a, r2, "2026-01-27", 0, "2026-01-27 10:30:00")
	insert(a, r1, "2026-01-04", 0, "2026-01-04 10:00:00")
	insert(b, r1, "2026-01-03", 0, "2026-01-03 12:00:00")
	insert(b, r1, "2026-01-09", 0, "2026-01-09 12:00:00")

	run := func(t *testing.T, name, phase string) []form13916ExecRow {
		t.Helper()
		return form13916ExecQuery(t, conn, blocks[name], "form13916tt-"+phase+"-"+strings.ToLower(name))
	}
	before := []form13916ExecRow{
		{"day": "2026-01-03", "rows_raw": "3", "keys": "2", "retracted_rows": "0", "max_computed_at": "2026-01-03 11:00:00", "org_n": "1"},
		{"day": "2026-01-05", "rows_raw": "2", "keys": "1", "retracted_rows": "1", "max_computed_at": "2026-01-06 09:00:00", "org_n": "1"},
		{"day": "2026-01-07", "rows_raw": "1", "keys": "1", "retracted_rows": "0", "max_computed_at": "2026-01-07 10:00:00", "org_n": "1"},
		{"day": "2026-01-09", "rows_raw": "0", "keys": "0", "retracted_rows": "0", "max_computed_at": "1970-01-01 00:00:00", "org_n": "1"},
		{"day": "2026-01-20", "rows_raw": "1", "keys": "1", "retracted_rows": "0", "max_computed_at": "2026-01-20 10:00:00", "org_n": "1"},
		{"day": "2026-01-27", "rows_raw": "2", "keys": "2", "retracted_rows": "0", "max_computed_at": "2026-01-27 10:30:00", "org_n": "1"},
	}
	mutant := []form13916ExecRow{
		{"day": "2026-01-03", "rows_raw": "0", "keys": "0", "retracted_rows": "0", "org_n": "0"},
		{"day": "2026-01-05", "rows_raw": "0", "keys": "0", "retracted_rows": "0", "org_n": "0"},
		{"day": "2026-01-07", "rows_raw": "0", "keys": "0", "retracted_rows": "0", "org_n": "0"},
		{"day": "2026-01-09", "rows_raw": "0", "keys": "0", "retracted_rows": "0", "org_n": "0"},
		{"day": "2026-01-20", "rows_raw": "0", "keys": "0", "retracted_rows": "0", "org_n": "0"},
		{"day": "2026-01-27", "rows_raw": "0", "keys": "0", "retracted_rows": "0", "org_n": "0"},
	}

	t.Run("T0_parts", func(t *testing.T) {
		rows := run(t, "TS0", "b")
		if len(rows) != 1 || rows[0]["tbl"] != table || rows[0]["max_rows_per_replica"] == "0" || rows[0]["max_bytes_per_replica"] == "0" || rows[0]["replicas"] == "0" {
			t.Fatalf("TS0 rows: %v", rows)
		}
	})
	t.Run("T1_before", func(t *testing.T) {
		form13916ExecWant(t, "TD1", run(t, "TD1", "b"), before)
	})
	t.Run("T1_same_read_twice", func(t *testing.T) {
		form13916ExecWant(t, "TD1", run(t, "TD1", "b2"), before)
	})
	t.Run("T2_mutant", func(t *testing.T) {
		form13916ExecWant(t, "TMO", run(t, "TMO", "b"), mutant)
	})
	t.Run("T1_write_arm", func(t *testing.T) {
		insert(a, r1, "2026-01-07", 0, "2026-01-30 10:00:00")
		after := append([]form13916ExecRow{}, before...)
		after[2] = form13916ExecRow{"day": "2026-01-07", "rows_raw": "1", "keys": "1", "retracted_rows": "0", "max_computed_at": "2026-01-07 10:00:00", "org_n": "1"}
		form13916ExecWant(t, "TD1", run(t, "TD1", "w"), after)
	})
	t.Run("T1_retraction_arm", func(t *testing.T) {
		insert(a, r3, "2026-01-20", 1, "2026-01-30 10:05:00")
		rows := run(t, "TD1", "r")
		form13916ExecWant(t, "TD1", rows[4:5], []form13916ExecRow{{"day": "2026-01-20", "rows_raw": "2", "keys": "1", "retracted_rows": "1", "max_computed_at": "2026-01-30 10:05:00", "org_n": "1"}})
	})
	t.Run("gates_fire", func(t *testing.T) {
		form13916ExecGatesFire(t, conn, blocks, []string{"TS0", "TD1", "TMO"}, "form13916tt")
	})
	t.Run("pass_path_work", func(t *testing.T) {
		form13916ExecPassPathWork(t, conn, blocks, []string{"TS0", "TD1", "TMO"}, "form13916tt", table, 2)
	})
	t.Run("T1_merge_arm", func(t *testing.T) {
		if err := conn.Exec(ctx, "SYSTEM START MERGES "+table); err != nil {
			t.Fatal(err)
		}
		if err := conn.Exec(ctx, "OPTIMIZE TABLE "+table+" FINAL"); err != nil {
			t.Fatal(err)
		}
		rows := run(t, "TD1", "m")
		form13916ExecWant(t, "TD1", rows[0:1], []form13916ExecRow{{"day": "2026-01-03", "rows_raw": "2", "keys": "2", "retracted_rows": "0", "max_computed_at": "2026-01-03 11:00:00", "org_n": "1"}})
	})
}

// INVARIANT (CHAOS-13916 finalize-ended read FORM exec leg): per target day the read of daily_metrics_run_marker names the
// winning row by the documented reader rule (greatest version, 'reopened' wins a tie), whether it is of an --exclude-family run
// (generation manual-daily:xt-), its finalized_at and the succeeded rows of such runs; a day with no row reads 0 / '' / 1970;
// another org and another day never count; a later 'succeeded' row of the run moves an in-flight day to ended; the org mutant
// reads nothing; each gate fires (code 395) with its cap at 0; the pass path reads no more rows than the gate's work math.
func TestForm13916FMExec1(t *testing.T) {
	const table = "daily_metrics_run_marker"
	blocks := form13916ExecBlocks(t, "testdata/form_13916_fm_1.sql", "d2fb78df5833d18c542253e22ea228026f9bf06c8df8bad1bebc352d642084c7", "FM1,FMO")
	conn := form13916ExecSetup(t, table)
	ctx := context.Background()
	insert := func(org, day, generation, state, finalized string, version int) {
		t.Helper()
		q := "INSERT INTO " + table + " (org_id, target_day, generation, state, finalized_at, version) VALUES ('" + org + "', '" + day + "', '" +
			generation + "', '" + state + "', '" + finalized + "', " + strconv.Itoa(version) + ")"
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	const a, b = "aaaaaaaa-0000-4000-8000-00000000000a", "bbbbbbbb-0000-4000-8000-00000000000b"
	const xt, old, other = "manual-daily:xt-0123456789abcdef", "scheduled:fixture-1", "scheduled:fixture-2"
	insert(a, "2026-01-03", old, "succeeded", "2026-01-04 01:00:00", 100)
	insert(a, "2026-01-03", xt, "reopened", "2026-01-30 09:10:00", 200)
	insert(a, "2026-01-03", xt, "succeeded", "2026-01-30 09:40:00", 300)
	insert(a, "2026-01-05", old, "succeeded", "2026-01-06 01:00:00", 100)
	insert(a, "2026-01-05", xt, "reopened", "2026-01-30 09:10:00", 200)
	insert(a, "2026-01-07", xt, "succeeded", "2026-01-30 09:40:00", 300)
	insert(a, "2026-01-07", xt, "reopened", "2026-01-30 09:41:00", 300)
	insert(a, "2026-01-20", xt, "succeeded", "2026-01-30 09:40:00", 300)
	insert(a, "2026-01-20", other, "succeeded", "2026-01-30 09:50:00", 400)
	insert(a, "2026-01-27", xt, "succeeded", "2026-01-30 09:45:00", 300)
	insert(a, "2026-01-04", xt, "succeeded", "2026-01-30 09:45:00", 300)
	insert(b, "2026-01-03", xt, "succeeded", "2026-01-30 09:45:00", 900)
	insert(b, "2026-01-09", xt, "succeeded", "2026-01-30 09:45:00", 900)

	run := func(t *testing.T, name, phase string) []form13916ExecRow {
		t.Helper()
		return form13916ExecQuery(t, conn, blocks[name], "form13916fm-"+phase+"-"+strings.ToLower(name))
	}
	expected := []form13916ExecRow{
		{"day": "2026-01-03", "marker_rows": "3", "win_state": "succeeded", "win_xt": "1", "win_finalized_at": "2026-01-30 09:40:00", "xt_succeeded": "1"},
		{"day": "2026-01-05", "marker_rows": "2", "win_state": "reopened", "win_xt": "1", "win_finalized_at": "2026-01-30 09:10:00", "xt_succeeded": "0"},
		{"day": "2026-01-07", "marker_rows": "2", "win_state": "succeeded", "win_xt": "1", "win_finalized_at": "2026-01-30 09:41:00", "xt_succeeded": "1"},
		{"day": "2026-01-09", "marker_rows": "0", "win_state": "", "win_xt": "0", "win_finalized_at": "1970-01-01 00:00:00", "xt_succeeded": "0"},
		{"day": "2026-01-20", "marker_rows": "2", "win_state": "succeeded", "win_xt": "0", "win_finalized_at": "2026-01-30 09:50:00", "xt_succeeded": "1"},
		{"day": "2026-01-27", "marker_rows": "1", "win_state": "succeeded", "win_xt": "1", "win_finalized_at": "2026-01-30 09:45:00", "xt_succeeded": "1"},
	}

	t.Run("F1_rows", func(t *testing.T) {
		rows := run(t, "FM1", "a")
		form13916ExecWant(t, "FM1", rows, expected)
		for _, r := range rows {
			if r["read_at"] == "" || r["read_at"] == "1970-01-01 00:00:00" {
				t.Fatalf("FM1: read_at %q", r["read_at"])
			}
		}
	})
	t.Run("F2_mutant", func(t *testing.T) {
		zero := make([]form13916ExecRow, len(expected))
		for i, e := range expected {
			zero[i] = form13916ExecRow{"day": e["day"], "marker_rows": "0", "win_state": "", "win_xt": "0", "win_finalized_at": "1970-01-01 00:00:00", "xt_succeeded": "0"}
		}
		form13916ExecWant(t, "FMO", run(t, "FMO", "a"), zero)
	})
	t.Run("F1_ended_after_finalize", func(t *testing.T) {
		insert(a, "2026-01-05", xt, "succeeded", "2026-01-30 09:55:00", 400)
		rows := run(t, "FM1", "e")
		form13916ExecWant(t, "FM1", rows[1:2], []form13916ExecRow{{"day": "2026-01-05", "marker_rows": "3", "win_state": "succeeded", "win_xt": "1", "win_finalized_at": "2026-01-30 09:55:00", "xt_succeeded": "1"}})
	})
	t.Run("gates_fire", func(t *testing.T) {
		form13916ExecGatesFire(t, conn, blocks, []string{"FM1", "FMO"}, "form13916fm")
	})
	t.Run("pass_path_work", func(t *testing.T) {
		form13916ExecPassPathWork(t, conn, blocks, []string{"FM1", "FMO"}, "form13916fm", table, 1)
	})
}
