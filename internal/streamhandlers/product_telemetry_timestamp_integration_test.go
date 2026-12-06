//go:build integration

package streamhandlers

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/streamrunner"
)

// The timestamps the consumer accepts are stored by a real ClickHouse exactly as sent, at both ends of
// the range the Go driver encodes (a year-2500 timestamp used to come back as 1915).
//
// The table keeps an event for 180 days: migration 041 declares
// `TTL toDateTime(occurred_at) + INTERVAL 180 DAY DELETE`. toDateTime is UInt32 (1970-01-01 to
// 2106-02-07 06:28:15), so for a late timestamp the sum wraps past the limit and evaluates to a time in
// 1970: the row is expired. Measured on clickhouse-server 26.7.38.18 (the CI image): the TTL value of
// 2105-08-11 06:28:15.999 is 4294967295 (2106-02-07 06:28:15, kept), of 06:28:16.999 exactly 0 (the
// epoch) and of 06:28:17.000 1 (deleted at insert). A row whose TTL value is exactly 0 was read back in 40
// of 40 rounds and once in CI was not (that path is not reproduced), so this test asserts the TTL
// values themselves and makes no storage claim for the 0 row. The old Python consumer wrote the same table
// with the same TTL (this migration), so the loss of late rows is not new with the Go consumer; whether to
// refuse such timestamps at intake is a product call (CHAOS-7617).
// An early timestamp wraps the other way (1899-12-31 evaluates to 2036) and its row is deleted then.
func TestProductTelemetryStoresTimestampsAtTheDriverRangeEdgesExactly(t *testing.T) {
	ctx, conn := newProjectMembershipConn(t)
	handler, err := NewProductTelemetryHandler(conn)
	if err != nil {
		t.Fatal(err)
	}
	const gone = "gone"         // accepted by the intake, deleted by the table TTL
	const accepted = "accepted" // accepted by the intake; its TTL value is 0, so its storage is not asserted
	assertProductTelemetryTTLEdge(t, ctx, conn)
	cases := map[string]string{
		//ttlclock:allow driver range edge kept on purpose: toDateTime wraps the pre-1970 value to 2036-02-06, so the row lives until the wrapped TTL 2036-08-04; named, not fixed
		"1899-12-31T00:00:00Z":
		//ttlclock:allow driver range edge kept on purpose: toDateTime wraps the pre-1970 value to 2036-02-06, so the row lives until the wrapped TTL 2036-08-04; named, not fixed
		"1899-12-31 00:00:00.000",
		//ttlclock:allow driver range edge kept on purpose: toDateTime wraps the pre-1970 value to 2036-02-07, so the row lives until the wrapped TTL 2036-08-05; named, not fixed
		"1900-01-01T00:00:00":
		//ttlclock:allow driver range edge kept on purpose: toDateTime wraps the pre-1970 value to 2036-02-07, so the row lives until the wrapped TTL 2036-08-05; named, not fixed
		"1900-01-01 00:00:00.000",
		"2105-08-11T06:28:16.999Z": accepted, // TTL value exactly 0
		"2105-08-11T06:28:17Z":     gone,     // TTL value 1: deleted at insert
		"2262-04-11T23:47:16.854Z": gone,
		"2263-01-01T00:00:00Z":     "", // refused, never stored
	}
	// A timestamp with an offset, from the clock: a fixed one would be past the 180-day TTL one day.
	recent := time.Now().UTC().Add(-24 * time.Hour).Truncate(time.Second)
	cases[recent.In(time.FixedZone("", 5*3600+30*60)).Format(time.RFC3339)] = recent.Format("2006-01-02 15:04:05.000")
	ids := map[string]string{}
	n := 0
	for ts, want := range cases {
		n++
		event := map[string]any{"name": "page_viewed", "schemaVersion": "1", "eventId": fmt.Sprintf("edge-%d", n), "ts": ts, "sessionId": "s", "anonymousUserId": "a", "payload": map[string]any{}}
		err := handler.Handle(ctx, intakeEntryFor(t, event))
		if want == "" {
			if !streamrunner.IsPermanent(err) {
				t.Fatalf("%s: err = %v, want a permanent refusal", ts, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", ts, err)
		}
		ids[ts] = event["eventId"].(string)
	}
	// Apply the TTL now instead of whenever the background merge runs, so the readback below is the
	// settled state and not a race with it.
	if err := conn.Exec(ctx, "OPTIMIZE TABLE product_telemetry_events FINAL"); err != nil {
		t.Fatal(err)
	}
	for ts, want := range cases {
		id, handled := ids[ts]
		if !handled || want == accepted {
			continue
		}
		var got string
		err := conn.QueryRow(ctx, "SELECT toString(occurred_at) FROM product_telemetry_events WHERE event_id = ?", id).Scan(&got)
		if want == gone {
			if err == nil {
				t.Fatalf("ts %s is stored as %s, want it deleted by the table TTL (the boundary moved)", ts, got)
			}
			if !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("ts %s: %v", ts, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("ts %s: %v", ts, err)
		}
		if got != want {
			t.Fatalf("ts %s stored as %s, want %s", ts, got, want)
		}
	}
}

// productTelemetryTTL is the TTL expression of product_telemetry_events as the CI ClickHouse shows the migrated table.
const productTelemetryTTL = "toDateTime(occurred_at) + toIntervalDay(180)"

// assertProductTelemetryTTLEdge pins the TTL wrap edge by value, with no table data, merge or clock: the migrated
// table holds productTelemetryTTL, and that expression gives these UInt32 values at the edge.
func assertProductTelemetryTTLEdge(t *testing.T, ctx context.Context, conn driver.Conn) {
	t.Helper()
	var engine string
	if err := conn.QueryRow(ctx, "SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name = 'product_telemetry_events'").Scan(&engine); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(engine, "TTL "+productTelemetryTTL) {
		t.Errorf("product_telemetry_events engine %q holds no TTL %q", engine, productTelemetryTTL)
	}
	for ts, want := range map[string]uint32{
		"2105-08-11 06:28:15.999": 4294967295,
		"2105-08-11 06:28:16.999": 4294967295,
		"2105-08-11 06:28:17.000": 1,
	} {
		var got uint32
		if err := conn.QueryRow(ctx, "SELECT toUInt32("+productTelemetryTTL+") FROM (SELECT toDateTime64(?, 3, 'UTC') AS occurred_at)", ts).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("TTL value of %s = %d, want %d", ts, got, want)
		}
	}
}
