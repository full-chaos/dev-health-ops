//go:build integration

package streamhandlers

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DIAGNOSTIC ONLY (lane branch, never merged): measures why the kept TTL edge row of
// TestProductTelemetryStoresTimestampsAtTheDriverRangeEdgesExactly is sometimes not read back. It fails at the end so CI
// prints every line.
func TestDiagProductTelemetryTTLEdge(t *testing.T) {
	ctx, conn := newProjectMembershipConn(t)
	handler, err := NewProductTelemetryHandler(conn)
	if err != nil {
		t.Fatal(err)
	}
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("DIAG image %s version %s", containers.ClickHouseImage, version)
	for _, ts := range []string{"2105-08-11 06:28:15.999", "2105-08-11 06:28:16.999", "2105-08-11 06:28:17.000"} {
		var ttl uint32
		var shown string
		if err := conn.QueryRow(ctx, "SELECT toUInt32(toDateTime(toDateTime64(?, 3, 'UTC')) + INTERVAL 180 DAY), toString(toDateTime(toDateTime64(?, 3, 'UTC')) + INTERVAL 180 DAY)", ts, ts).Scan(&ttl, &shown); err != nil {
			t.Fatal(err)
		}
		t.Logf("DIAG ttl-expr %s -> %d (%s)", ts, ttl, shown)
	}
	recent := time.Now().UTC().Add(-24 * time.Hour).Truncate(time.Second)
	stamps := []string{
		"1899-12-31T00:00:00Z", "1900-01-01T00:00:00", "2105-08-11T06:28:16.999Z", "2105-08-11T06:28:17Z",
		"2262-04-11T23:47:16.854Z", recent.In(time.FixedZone("", 5*3600+30*60)).Format(time.RFC3339),
	}
	const edge = "2105-08-11T06:28:16.999Z"
	parts := func(round int, when string) {
		rows, err := conn.Query(ctx, "SELECT name, partition, rows, delete_ttl_info_min, delete_ttl_info_max FROM system.parts WHERE database = currentDatabase() AND table = 'product_telemetry_events' AND active ORDER BY partition, name")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var lines []string
		for rows.Next() {
			var name, partition string
			var count uint64
			var ttlMin, ttlMax time.Time
			if err := rows.Scan(&name, &partition, &count, &ttlMin, &ttlMax); err != nil {
				t.Fatal(err)
			}
			lines = append(lines, fmt.Sprintf("%s p=%s rows=%d ttl=[%s..%s]", name, partition, count, ttlMin.UTC().Format(time.DateTime), ttlMax.UTC().Format(time.DateTime)))
		}
		t.Logf("DIAG r%02d %s parts: %s", round, when, strings.Join(lines, " | "))
	}
	edgeCount := func(id, final string) uint64 {
		var n uint64
		if err := conn.QueryRow(ctx, "SELECT count() FROM product_telemetry_events "+final+" WHERE event_id = ?", id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	losses, wraps := 0, 0
	for round := 1; round <= 40; round++ {
		if err := conn.Exec(ctx, "TRUNCATE TABLE product_telemetry_events"); err != nil {
			t.Fatal(err)
		}
		order := rand.New(rand.NewSource(int64(round))).Perm(len(stamps))
		var edgeID string
		var sequence []string
		for position, index := range order {
			ts := stamps[index]
			id := fmt.Sprintf("diag-%d-%d", round, position)
			event := map[string]any{"name": "page_viewed", "schemaVersion": "1", "eventId": id, "ts": ts, "sessionId": "s", "anonymousUserId": "a", "payload": map[string]any{}}
			if err := handler.Handle(ctx, intakeEntryFor(t, event)); err != nil {
				t.Fatalf("r%02d %s: %v", round, ts, err)
			}
			if ts == edge {
				edgeID = id
			}
			sequence = append(sequence, ts)
		}
		var edgePart string
		if err := conn.QueryRow(ctx, "SELECT _part FROM product_telemetry_events WHERE event_id = ?", edgeID).Scan(&edgePart); err != nil {
			edgePart = "none: " + err.Error()
		}
		before, beforeFinal := edgeCount(edgeID, ""), edgeCount(edgeID, "FINAL")
		t.Logf("DIAG r%02d order %s; edge part %s; edge before optimize plain=%d final=%d", round, strings.Join(sequence, ","), edgePart, before, beforeFinal)
		parts(round, "after-insert")
		if err := conn.Exec(ctx, "OPTIMIZE TABLE product_telemetry_events FINAL"); err != nil {
			t.Fatal(err)
		}
		after, afterFinal := edgeCount(edgeID, ""), edgeCount(edgeID, "FINAL")
		parts(round, "after-optimize")
		var ttlMax time.Time
		if err := conn.QueryRow(ctx, "SELECT delete_ttl_info_max FROM system.parts WHERE database = currentDatabase() AND table = 'product_telemetry_events' AND active AND partition = '210508'").Scan(&ttlMax); err == nil && ttlMax.Year() < 2000 && !ttlMax.IsZero() {
			wraps++
		}
		if before == 0 || after == 0 || beforeFinal == 0 || afterFinal == 0 {
			losses++
		}
		t.Logf("DIAG r%02d edge after optimize plain=%d final=%d; partition 210508 ttl max %s", round, after, afterFinal, ttlMax.UTC().Format(time.DateTime))
	}
	t.Errorf("DIAG done: %d of 40 rounds lost the edge row; %d rounds had a 1970-era ttl max on partition 210508 (diagnostic: fails only to print)", losses, wraps)
}
