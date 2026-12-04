//go:build integration

package daily

// CHAOS-9889: a repository whose 30-day window held no churned line has no rework churn ratio. The writer stores NULL in
// repo_metrics_daily.rework_churn_ratio_30d, and both compounding risk reads of the column load it as a missing churn
// input (nil), never 0. The row itself is still returned: its other inputs count, only the churn input is missing.

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/compoundingrisk"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/repouser"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

func TestReworkChurnRatioWithoutFileStatsIsStoredAndReadAsMissing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close(context.Background())
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	chschema.CreateTables(ctx, t, conn, "repo_metrics_daily")

	const org = "98890000-0000-4000-8000-0000000000c0"
	var (
		day        = time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
		unknown    = uuid.MustParse("98890000-0000-4000-8000-0000000000c1")
		measured   = uuid.MustParse("98890000-0000-4000-8000-0000000000c2")
		superseded = uuid.MustParse("98890000-0000-4000-8000-0000000000c3")
		earlier    = time.Date(2026, 1, 11, 1, 0, 0, 0, time.UTC)
		later      = time.Date(2026, 1, 11, 2, 0, 0, 0, time.UTC)
	)
	quarter, half := 0.25, 0.5
	writer, err := repouser.NewWriter(conn)
	if err != nil {
		t.Fatal(err)
	}
	write := func(rows ...repouser.RepoMetric) {
		t.Helper()
		if _, _, _, err := writer.WriteResult(ctx, repouser.Result{RepoMetrics: rows}, org); err != nil {
			t.Fatal(err)
		}
	}
	// superseded: an older version measured 0.5, the newest version of the day has no ratio. The newest wins as a
	// missing value; the older 0.5 never comes back.
	write(repouser.RepoMetric{RepoID: superseded, Day: day, CommitsCount: 1, ReworkChurnRatio30d: &half, SingleOwnerFileRatio30d: 0.4, BusFactor: 2, ComputedAt: earlier})
	write(
		repouser.RepoMetric{RepoID: unknown, Day: day, CommitsCount: 2, SingleOwnerFileRatio30d: 0.6, CodeOwnershipGini: 0.3, BusFactor: 1, ComputedAt: later},
		repouser.RepoMetric{RepoID: measured, Day: day, CommitsCount: 3, ReworkChurnRatio30d: &quarter, SingleOwnerFileRatio30d: 0.2, BusFactor: 4, ComputedAt: later},
		repouser.RepoMetric{RepoID: superseded, Day: day, CommitsCount: 1, SingleOwnerFileRatio30d: 0.4, BusFactor: 2, ComputedAt: later},
	)

	var stored, nulls uint64
	if err := conn.QueryRow(ctx, `SELECT count(), countIf(rework_churn_ratio_30d IS NULL) FROM repo_metrics_daily
WHERE org_id = ? AND repo_id = toUUID(?)`, org, unknown.String()).Scan(&stored, &nulls); err != nil {
		t.Fatal(err)
	}
	if stored != 1 || nulls != 1 {
		t.Fatalf("stored rows of the repository with no file stats = %d, NULL ratios = %d; want 1 and 1 (NULL, never 0)", stored, nulls)
	}

	// The loader of the build before 179 scanned the column into a plain
	// float64. On a NULL row that scan errors, so an old worker pod that reads a
	// day a new pod wrote fails its compounding risk load: the roll order is the
	// migration, then the workers image, and a rollback of the image runs the
	// rollback file at once.
	var oldScan float64
	if err := conn.QueryRow(ctx, `SELECT rework_churn_ratio_30d FROM repo_metrics_daily
WHERE org_id = ? AND repo_id = toUUID(?)`, org, unknown.String()).Scan(&oldScan); err == nil {
		t.Errorf("a plain float64 scan of a NULL ratio returned %v with no error; the old loader would read NULL as a value", oldScan)
	}

	loader, err := compoundingrisk.NewClickHouseLoader(conn)
	if err != nil {
		t.Fatal(err)
	}
	partition, err := loader.LoadRepoMetrics(ctx, org, []uuid.UUID{unknown, measured, superseded}, day)
	if err != nil {
		t.Fatalf("LoadRepoMetrics: %v", err)
	}
	orgWide, err := loader.LoadRepoMetricsForOrgDay(ctx, org, day)
	if err != nil {
		t.Fatalf("LoadRepoMetricsForOrgDay: %v", err)
	}
	for read, rows := range map[string][]compoundingrisk.RepoMetricsRow{"LoadRepoMetrics": partition, "LoadRepoMetricsForOrgDay": orgWide} {
		byRepo := map[string]compoundingrisk.RepoMetricsRow{}
		for _, row := range rows {
			byRepo[row.RepoID] = row
		}
		if len(rows) != 3 || len(byRepo) != 3 {
			t.Fatalf("%s: %d rows (%d repositories), want 3: a NULL ratio must not drop the row", read, len(rows), len(byRepo))
		}
		for _, repo := range []uuid.UUID{unknown, superseded} {
			row := byRepo[repo.String()]
			if row.ReworkChurnRatio30D != nil {
				t.Errorf("%s %s: rework churn = %v, want missing (nil), never 0 or an older version's value", read, repo, *row.ReworkChurnRatio30D)
			}
			if row.SingleOwnerFileRatio30D == nil || row.BusFactor == nil {
				t.Errorf("%s %s: the other inputs of the row were lost: %+v", read, repo, row)
			}
		}
		if got := byRepo[measured.String()].ReworkChurnRatio30D; got == nil || *got != quarter {
			t.Errorf("%s %s: rework churn = %v, want %v", read, measured, got, quarter)
		}

		records := compoundingrisk.ComputeForRepos(day, org, rows, nil, nil, later,
			compoundingrisk.DefaultWeights, compoundingrisk.DefaultThresholds, compoundingrisk.DefaultReferences)
		for _, record := range records {
			if record.ScopeID != unknown.String() {
				continue
			}
			if record.ReworkChurn != nil || record.ChurnNorm != nil {
				t.Errorf("%s: compounding risk churn of %s = %v / norm %v, want missing", read, unknown, record.ReworkChurn, record.ChurnNorm)
			}
		}
	}
}
