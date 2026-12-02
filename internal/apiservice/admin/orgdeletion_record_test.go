package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
)

// recCall is one statement a recDB saw: "BEGIN", "COMMIT", "ROLLBACK", the folded SQL, or "tx:" and the folded SQL of a
// statement in the transaction, with its arguments.
type recCall struct {
	sql  string
	args []any
}

// recDB is a pgDB for a whole org delete: every count(*) answers the table's entry in counts, a DELETE removes that
// many rows, every other write touches one row. failTx fails the transaction statement that holds it, failTop the
// statement outside a transaction that holds it.
type recDB struct {
	mu      sync.Mutex
	calls   []recCall
	counts  map[string]int64
	failTx  string
	failTop string
}

var errRecFailed = errors.New("recDB: the statement failed")

func (d *recDB) add(step string, args []any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, recCall{step, args})
}

// tableAfter is the word after "FROM " in the folded SQL.
func tableAfter(sql string) string {
	_, rest, ok := strings.Cut(sql, "FROM ")
	if !ok {
		return ""
	}
	return strings.Fields(rest)[0]
}

func (d *recDB) exec(prefix, sql string, args []any, fail string) (pgconn.CommandTag, error) {
	flat := fold(sql)
	d.add(prefix+flat, args)
	if fail != "" && strings.Contains(flat, fail) {
		return pgconn.CommandTag{}, errRecFailed
	}
	switch {
	case strings.HasPrefix(flat, "DELETE FROM "):
		return pgconn.NewCommandTag(fmt.Sprintf("DELETE %d", d.counts[tableAfter(flat)])), nil
	case strings.HasPrefix(flat, "INSERT "):
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (d *recDB) queryRow(prefix, sql string, args []any) pgx.Row {
	flat := fold(sql)
	d.add(prefix+flat, args)
	switch {
	case strings.HasPrefix(flat, "SELECT count(*) FROM "):
		return recRow{value: d.counts[tableAfter(flat)]}
	case strings.HasPrefix(flat, "SELECT EXISTS "):
		return recRow{value: false}
	case strings.Contains(flat, "FROM org_deletion_records") && len(args) > 0:
		return d.openRun(fmt.Sprint(args[0]))
	}
	return recRow{err: pgx.ErrNoRows}
}

func (d *recDB) Begin(context.Context) (pgx.Tx, error) {
	d.add("BEGIN", nil)
	return &recTx{db: d}, nil
}

func (d *recDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return d.exec("", sql, args, d.failTop)
}

func (d *recDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	d.add(fold(sql), args)
	return &recRows{}, nil
}

func (d *recDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return d.queryRow("", sql, args)
}

// recTx is a recDB transaction; a Rollback after the Commit sends nothing.
type recTx struct {
	pgx.Tx
	db   *recDB
	done bool
}

func (t *recTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return t.db.exec("tx:", sql, args, t.db.failTx)
}

func (t *recTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return t.db.queryRow("tx:", sql, args)
}

func (t *recTx) Commit(context.Context) error {
	t.done = true
	t.db.add("COMMIT", nil)
	return nil
}

func (t *recTx) Rollback(context.Context) error {
	if !t.done {
		t.done = true
		t.db.add("ROLLBACK", nil)
	}
	return nil
}

type recRow struct {
	value any
	err   error
}

func (r recRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	switch target := dest[0].(type) {
	case *int64:
		*target = r.value.(int64)
	case *bool:
		*target = r.value.(bool)
	case *uuid.UUID:
		*target = r.value.(uuid.UUID)
	default:
		return fmt.Errorf("recRow: cannot scan into %T", dest[0])
	}
	return nil
}

type recRows struct{ pgx.Rows }

func (*recRows) Next() bool { return false }
func (*recRows) Close()     {}
func (*recRows) Err() error { return nil }

func (d *recDB) steps() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, len(d.calls))
	for i, call := range d.calls {
		out[i] = call.sql
	}
	return out
}

// recordOf is one org_deletion_records insert: its step index, whether it ran in the transaction, and its values by column.
type recordOf struct {
	index  int
	inTx   bool
	values map[string]string
}

// records are the org_deletion_records inserts, in order, each value as fmt prints it (an absent actor is "<nil>").
func (d *recDB) records(t *testing.T) []recordOf {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	out, err := d.parseRecords()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// parseRecords reads the inserts from the log; the caller holds mu.
func (d *recDB) parseRecords() ([]recordOf, error) {
	var out []recordOf
	for i, call := range d.calls {
		sql := strings.TrimPrefix(call.sql, "tx:")
		if !strings.HasPrefix(sql, "INSERT INTO org_deletion_records (") {
			continue
		}
		list, _, _ := strings.Cut(strings.TrimPrefix(sql, "INSERT INTO org_deletion_records ("), ")")
		columns := strings.Split(list, ", ")
		if len(columns) != len(call.args) {
			return nil, fmt.Errorf("%d columns, %d values: %s", len(columns), len(call.args), call.sql)
		}
		values := map[string]string{}
		for j, column := range columns {
			values[column] = fmt.Sprint(call.args[j])
		}
		out = append(out, recordOf{index: i, inTx: strings.HasPrefix(call.sql, "tx:"), values: values})
	}
	return out, nil
}

// openRun answers a read of org_deletion_records for the organization's latest committed postgres_purged run with no
// clickhouse_purged row, from the inserts the log holds (a transaction insert counts once COMMIT follows it).
func (d *recDB) openRun(org string) recRow {
	d.mu.Lock()
	defer d.mu.Unlock()
	records, err := d.parseRecords()
	if err != nil {
		return recRow{err: err}
	}
	closed := map[string]bool{}
	for _, record := range records {
		if record.values["event"] == "clickhouse_purged" {
			closed[record.values["run_id"]] = true
		}
	}
	open := ""
	for _, record := range records {
		committed := !record.inTx || (record.index+1 < len(d.calls) && d.calls[record.index+1].sql == "COMMIT")
		if record.values["event"] == "postgres_purged" && record.values["deleted_org_id"] == org && committed && !closed[record.values["run_id"]] {
			open = record.values["run_id"]
		}
	}
	if open == "" {
		return recRow{err: pgx.ErrNoRows}
	}
	return recRow{value: uuid.MustParse(open)}
}

// recClickHouse is a ClickHouse with the one org table "events"; conn records every ALTER DELETE.
func recClickHouse(conn *closableConn) func(context.Context) (*orgDeletionClickHouse, error) {
	return func(context.Context) (*orgDeletionClickHouse, error) {
		return &orgDeletionClickHouse{conn: driver.Conn(conn), tables: []ChTable{{Name: "events", OrgIDType: "String"}}}, nil
	}
}

func recConn(counts map[string]uint64, execErrs map[string]error) *closableConn {
	return &closableConn{countingConn: countingConn{counts: counts, execErrs: execErrs}}
}

func recHandlers(db *recDB, conn *closableConn, logs io.Writer) *handlers {
	return &handlers{store: pgStore{Pool: db, Now: time.Now}, logger: slog.New(slog.NewJSONHandler(logs, nil)),
		openOrgDeletionClickHouse: recClickHouse(conn)}
}

func wantRecord(t *testing.T, what string, got recordOf, want map[string]string) {
	t.Helper()
	for column, value := range want {
		if got.values[column] != value {
			t.Errorf("%s: %s = %q, want %q (row %v)", what, column, got.values[column], value, got.values)
		}
	}
}

// CHAOS-11730: audit_logs goes with the organization, so a delete leaves its own record in org_deletion_records. The
// route writes one 'postgres_purged' row in the purge's transaction, after the last DELETE and before the COMMIT, with
// the acting user and the rows each DELETE removed; then one 'clickhouse_purged' row of the same run, on its own.
func TestOrgDeletionRouteLeavesADurableRecordInThePurgeTransaction(t *testing.T) {
	db := &recDB{counts: map[string]int64{"audit_logs": 2, "memberships": 1, "organizations": 1}}
	var logs bytes.Buffer
	recorder := deleteOrg(recHandlers(db, recConn(map[string]uint64{"events": 3}, nil), &logs), "", deleteActor)
	if recorder.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", recorder.Code, recorder.Body.String())
	}
	steps := db.steps()
	records := db.records(t)
	if len(records) != 2 {
		t.Fatalf("%d org_deletion_records inserts, want 2: %q", len(records), steps)
	}
	pg, ch := records[0], records[1]
	lastDelete := -1
	for i, step := range steps {
		if strings.HasPrefix(step, "tx:DELETE FROM ") {
			lastDelete = i
		}
	}
	if !pg.inTx || pg.index < lastDelete || pg.index+1 >= len(steps) || steps[pg.index+1] != "COMMIT" {
		t.Errorf("the Postgres record (step %d) is not the purge transaction's last statement before COMMIT: %q", pg.index, steps)
	}
	wantRecord(t, "postgres record", pg, map[string]string{
		"deleted_org_id": validUUID, "event": "postgres_purged", "source": "route", "actor_user_id": deleteActor.ID.String(),
		"org_row_deleted": "true", "postgres_total": "4",
	})
	var rows map[string]int64
	if err := json.Unmarshal([]byte(pg.values["postgres_rows"]), &rows); err != nil || rows["audit_logs"] != 2 || rows["memberships"] != 1 || rows["organizations"] != 1 {
		t.Errorf("postgres_rows = %s (%v), want audit_logs 2, memberships 1, organizations 1", pg.values["postgres_rows"], err)
	}
	if ch.inTx || ch.index < pg.index {
		t.Errorf("the ClickHouse record (step %d, in tx %v) is not written on its own after the commit", ch.index, ch.inTx)
	}
	wantRecord(t, "clickhouse record", ch, map[string]string{
		"deleted_org_id": validUUID, "event": "clickhouse_purged", "source": "route", "actor_user_id": deleteActor.ID.String(),
		"run_id": pg.values["run_id"], "clickhouse_total": "3", "clickhouse_tables": "1", "clickhouse_failed_tables": "0",
	})
	if pg.values["id"] == ch.values["id"] {
		t.Errorf("both records have the id %s", pg.values["id"])
	}
}

// An incomplete ClickHouse purge answers 500 as before and leaves a 'clickhouse_incomplete' row naming how many tables
// failed. The repeat that completes it deletes no Postgres row, so it writes no postgres_purged row: it writes exactly one
// 'clickhouse_purged' row, under the run id of the open Postgres record. A further repeat writes nothing.
func TestOrgDeletionRecordsAnIncompleteClickHousePurgeAndItsRepeat(t *testing.T) {
	db := &recDB{counts: map[string]int64{"organizations": 1}}
	var logs bytes.Buffer
	failing := recConn(map[string]uint64{"events": 3}, map[string]error{"events": errors.New("mutation refused")})
	if code := deleteOrg(recHandlers(db, failing, &logs), "", deleteActor).Code; code != http.StatusInternalServerError {
		t.Fatalf("first run: %d, want 500", code)
	}
	first := db.records(t)
	if len(first) != 2 {
		t.Fatalf("first run: %d records, want 2: %q", len(first), db.steps())
	}
	wantRecord(t, "first run, clickhouse record", first[1], map[string]string{
		"event": "clickhouse_incomplete", "run_id": first[0].values["run_id"], "clickhouse_tables": "1", "clickhouse_failed_tables": "1",
	})

	db.counts = map[string]int64{}
	if code := deleteOrg(recHandlers(db, recConn(nil, nil), &logs), "", deleteActor).Code; code != http.StatusOK {
		t.Fatalf("recovery: %d, want 200", code)
	}
	all := db.records(t)
	if len(all) != 3 {
		t.Fatalf("after the recovery: %d records, want 3 (one new clickhouse row): %v", len(all), all)
	}
	wantRecord(t, "recovery", all[2], map[string]string{
		"event": "clickhouse_purged", "run_id": first[0].values["run_id"], "clickhouse_failed_tables": "0", "deleted_org_id": validUUID,
	})

	if code := deleteOrg(recHandlers(db, recConn(nil, nil), &logs), "", deleteActor).Code; code != http.StatusOK {
		t.Fatalf("repeat after the recovery: %d, want 200", code)
	}
	if again := db.records(t); len(again) != 3 {
		t.Errorf("a repeat after the recovery wrote %d records, want none: %v", len(again)-3, again[3:])
	}
}

// A repeat of a complete route delete removes nothing and writes no record.
func TestOrgDeletionRouteRepeatWritesNoRecord(t *testing.T) {
	db := &recDB{counts: map[string]int64{"audit_logs": 2, "organizations": 1}}
	if code := deleteOrg(recHandlers(db, recConn(nil, nil), io.Discard), "", deleteActor).Code; code != http.StatusOK {
		t.Fatalf("delete: %d", code)
	}
	if got := len(db.records(t)); got != 2 {
		t.Fatalf("delete: %d records, want 2", got)
	}
	db.counts = map[string]int64{}
	if code := deleteOrg(recHandlers(db, recConn(nil, nil), io.Discard), "", deleteActor).Code; code != http.StatusOK {
		t.Fatalf("repeat: %d", code)
	}
	if records := db.records(t); len(records) != 2 {
		t.Errorf("the repeat wrote %d records, want none: %v", len(records)-2, records[2:])
	}
}

// A repeat of a complete operator-verb delete removes nothing and writes no record.
func TestOperatorOrgDeleteRepeatWritesNoRecord(t *testing.T) {
	actor := uuid.MustParse("00000000-0000-4000-8000-00000000a730")
	db := &recDB{counts: map[string]int64{"organizations": 1}}
	o := Operator{db: db, Provisioner: &fakeProvisioner{db: &provisionDB{}}}
	ctx := policy.WithUser(context.Background(), &policy.User{})
	for run := 1; run <= 2; run++ {
		h := o.orgDeleteHandlers(DeleteOrgConfig{Actor: actor.String()}, nil, false)
		h.openOrgDeletionClickHouse = recClickHouse(recConn(nil, nil))
		if _, err := h.deleteOrganizationData(ctx, uuid.MustParse(validUUID), false); err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		db.counts = map[string]int64{}
	}
	if records := db.records(t); len(records) != 2 {
		t.Errorf("%d records after a delete and its repeat, want 2 (the first run's): %v", len(records), records)
	}
}

// A delete of an id that never existed removes nothing and writes no record.
func TestOrgDeletionOfAnIdThatNeverExistedWritesNoRecord(t *testing.T) {
	db := &recDB{counts: map[string]int64{}}
	if code := deleteOrg(recHandlers(db, recConn(nil, nil), io.Discard), "", deleteActor).Code; code != http.StatusOK {
		t.Fatalf("delete: %d", code)
	}
	if records := db.records(t); len(records) != 0 {
		t.Errorf("a delete of an unknown id wrote %d records: %v", len(records), records)
	}
}

// The operator verb's record names the source "cli" and the --actor id resolved at the deprovision call (the context holds
// an empty policy user).
func TestOperatorOrgDeleteRecordsTheResolvedActor(t *testing.T) {
	actor := uuid.MustParse("00000000-0000-4000-8000-00000000a730")
	db := &recDB{counts: map[string]int64{"organizations": 1}}
	o := Operator{db: db, Provisioner: &fakeProvisioner{db: &provisionDB{}}}
	h := o.orgDeleteHandlers(DeleteOrgConfig{Actor: actor.String()}, nil, false)
	h.openOrgDeletionClickHouse = recClickHouse(recConn(nil, nil))
	ctx := policy.WithUser(context.Background(), &policy.User{})
	if _, err := h.deleteOrganizationData(ctx, uuid.MustParse(validUUID), false); err != nil {
		t.Fatalf("delete: %v", err)
	}
	records := db.records(t)
	if len(records) != 2 {
		t.Fatalf("%d records, want 2: %q", len(records), db.steps())
	}
	for i, record := range records {
		wantRecord(t, fmt.Sprintf("record %d", i), record, map[string]string{"source": "cli", "actor_user_id": actor.String(), "deleted_org_id": validUUID})
	}
}

// A failed record insert fails the delete inside the purge transaction: it rolls back, nothing is committed and no
// ClickHouse row is deleted.
func TestOrgDeletionRecordFailureDeletesNothing(t *testing.T) {
	db := &recDB{counts: map[string]int64{"audit_logs": 2, "organizations": 1}, failTx: "INSERT INTO org_deletion_records"}
	executed := recConn(map[string]uint64{"events": 3}, nil)
	var logs bytes.Buffer
	if code := deleteOrg(recHandlers(db, executed, &logs), "", deleteActor).Code; code != http.StatusInternalServerError {
		t.Fatalf("delete with a failing record: %d, want 500", code)
	}
	steps := db.steps()
	for _, step := range steps {
		if step == "COMMIT" {
			t.Fatalf("the purge committed although its record failed: %q", steps)
		}
	}
	if steps[len(steps)-1] != "ROLLBACK" {
		t.Errorf("last step %q, want ROLLBACK: %q", steps[len(steps)-1], steps)
	}
	if len(executed.execs) != 0 {
		t.Errorf("ClickHouse deletes ran after the failed Postgres purge: %q", executed.execs)
	}
}

// The ClickHouse record is written after Postgres committed: its failure is one ERROR line and the answer stays 200.
func TestOrgDeletionClickHouseRecordFailureKeepsTheAnswer(t *testing.T) {
	db := &recDB{counts: map[string]int64{"organizations": 1}, failTop: "INSERT INTO org_deletion_records"}
	var logs bytes.Buffer
	if code := deleteOrg(recHandlers(db, recConn(nil, nil), &logs), "", deleteActor).Code; code != http.StatusOK {
		t.Fatalf("delete: %d, want 200", code)
	}
	var named bool
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "org deletion record") {
			named = strings.Contains(line, `"level":"ERROR"`) && strings.Contains(line, validUUID)
		}
	}
	if !named {
		t.Errorf("no ERROR line with the org id names the unwritten record: %s", logs.String())
	}
}

// A dry run deletes nothing and writes no record.
func TestOrgDeletionDryRunWritesNoRecord(t *testing.T) {
	db := &recDB{counts: map[string]int64{"organizations": 1}}
	if code := deleteOrg(recHandlers(db, recConn(nil, nil), io.Discard), "?dry_run=true", deleteActor).Code; code != http.StatusOK {
		t.Fatalf("dry run: %d", code)
	}
	if records := db.records(t); len(records) != 0 {
		t.Errorf("a dry run wrote %d records", len(records))
	}
}

// The record is not organization data: the purge never deletes it, so a repeat delete of the same id keeps every earlier row.
func TestOrgDeletionRecordsIsNotAPurgeTarget(t *testing.T) {
	for _, target := range orgDeletionTargets {
		if target.Table == "org_deletion_records" {
			t.Errorf("org_deletion_records is a purge target: %+v", target)
		}
	}
}
