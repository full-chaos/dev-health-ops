//go:build integration

package datahealth

import (
	"context"
	"testing"
	"time"

	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/retractionseed"
)

// A team-set row (CHAOS-10665: row_view 'teamset', key "T-A<US>T-B", a huge value) of the run that wrote the org rows
// leaves the served lineage as it is: the row count is the org view's, the compute time the run's.
func TestMetricLineageIgnoresATeamSetRow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	store := retractionseed.Start(ctx, t)
	const insert = "INSERT INTO work_item_metrics_daily (org_id, day, computed_at, team_id, items_completed, row_view) VALUES (?, ?, '2026-01-03 03:04:05', ?, ?, ?)"
	for _, org := range []string{"org-10665-lineage-plain", "org-10665-lineage-planted"} {
		for _, day := range []string{"2026-01-01", "2026-01-02", "2026-01-03"} {
			if err := store.Conn.Exec(ctx, insert, org, day, "T-A", 1, "org"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.Conn.Exec(ctx, insert, "org-10665-lineage-planted", "2026-01-02", "T-A\x1fT-B", 900, "teamset"); err != nil {
		t.Fatal(err)
	}
	client, err := dhclickhouse.NewClickHouseQueryClientWithOptions(dhclickhouse.Options{DSN: store.URI})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	reader := &Reader{ClickHouse: client}
	plain, planted := reader.MetricLineage(ctx, "org-10665-lineage-plain", "throughput"), reader.MetricLineage(ctx, "org-10665-lineage-planted", "throughput")
	if plain == nil || planted == nil || plain.RowCount == nil || planted.RowCount == nil {
		t.Fatalf("no lineage: plain %+v, planted %+v", plain, planted)
	}
	if *planted.RowCount != *plain.RowCount || *plain.RowCount != 3 || !planted.ComputedAt.Equal(plain.ComputedAt) {
		t.Errorf("planted rowCount %d at %s, plain rowCount %d at %s: want 3 rows and one compute time for both",
			*planted.RowCount, planted.ComputedAt, *plain.RowCount, plain.ComputedAt)
	}
}
