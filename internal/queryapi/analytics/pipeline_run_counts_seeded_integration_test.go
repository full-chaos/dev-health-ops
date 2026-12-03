//go:build integration

package analytics

import (
	"context"
	"fmt"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
	dhclickhouse "github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// The pipeline run counts are sums over the newest daily row of each repository-day. A bucket that holds one row
// stored without a count (before migration 155, not yet recomputed) is NULL for that count, never 0; a stored 0 stays
// 0. The ORG series is the same sum over every repository, the one with no owning team too.
func TestPipelineRunCountsServeNewestRowSumsAndNullBuckets_RealClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	inst, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start ClickHouse test dependency: %v", err)
	}
	defer func() { _ = inst.Close(context.Background()) }()
	opts, err := stdclickhouse.ParseDSN(inst.URI)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := stdclickhouse.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	chschema.Apply(ctx, t, inst)
	exec := func(q string) {
		t.Helper()
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("seed %q: %v", q, err)
		}
	}

	const orgID = "org-14020"
	const repoA, repoB, repoC, repoD = "14020000-0000-4000-8000-0000000000a1", "14020000-0000-4000-8000-0000000000a2", "14020000-0000-4000-8000-0000000000a3", "14020000-0000-4000-8000-0000000000a4"
	const day1, day2 = "2026-01-02", "2026-01-03"
	for _, r := range []struct {
		repo, team, day, computedAt     string
		ok, failed, cancelled           int
		skipped, unfinished, staleCount string
	}{
		// An older row of the same repository-day: the newer row replaces it.
		{repoA, "'team-a'", day1, "2026-01-03 00:00:00", 100, 100, 100, "100", "100", "100"},
		{repoA, "'team-a'", day1, "2026-01-04 00:00:00", 7, 2, 3, "4", "5", "2"},
		{repoB, "'team-a'", day1, "2026-01-04 00:00:00", 10, 0, 1, "0", "1", "0"},
		// Stored before migration 155: no skipped, unfinished or stale count.
		{repoC, "'team-b'", day1, "2026-01-04 00:00:00", 4, 1, 2, "NULL", "NULL", "NULL"},
		// No owning team: in the ORG series only.
		{repoD, "NULL", day1, "2026-01-04 00:00:00", 1, 1, 0, "2", "0", "0"},
		{repoA, "'team-a'", day2, "2026-01-04 00:00:00", 2, 0, 0, "1", "0", "0"},
		{repoC, "'team-b'", day2, "2026-01-04 00:00:00", 3, 0, 1, "0", "2", "1"},
	} {
		exec(fmt.Sprintf("INSERT INTO testops_pipeline_metrics_daily (repo_id, day, pipelines_count, success_count, failure_count, cancelled_count, skipped_count, unfinished_count, other_count, unfinished_stale_count, team_id, org_id, computed_at) VALUES ('%s', '%s', %d, %d, %d, %d, %s, %s, 0, %s, %s, '%s', '%s')",
			r.repo, r.day, r.ok+r.failed+r.cancelled, r.ok, r.failed, r.cancelled, r.skipped, r.unfinished, r.staleCount, r.team, orgID, r.computedAt))
	}
	for _, o := range []struct{ repo, team string }{{repoA, "team-a"}, {repoB, "team-a"}, {repoC, "team-b"}} {
		for _, q := range ownerSeedSQL(orgID, o.repo, o.team) {
			exec(q)
		}
	}

	client, err := dhclickhouse.NewClickHouseQueryClientWithOptions(dhclickhouse.Options{DSN: inst.URI})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	series := func(measure model.MeasureInput) (map[string]map[string]*float64, map[string]*float64) {
		t.Helper()
		got, err := resolveOneTimeseries(ctx, client, orgID, tsInput(model.DimensionInputTeam, measure), false, nil, true)
		if err != nil {
			t.Fatalf("%s: %v", measure, err)
		}
		teams := map[string]map[string]*float64{}
		var org map[string]*float64
		for _, s := range got {
			days := map[string]*float64{}
			for _, b := range s.Buckets {
				days[b.Date.Time().Format("2006-01-02")] = b.Value
			}
			if s.Scope == model.TimeseriesScopeOrg {
				org = days
			} else {
				teams[s.DimensionValue] = days
			}
		}
		if org == nil {
			t.Errorf("%s: no ORG series", measure)
		}
		return teams, org
	}
	check := func(name string, days map[string]*float64, day string, want *float64) {
		t.Helper()
		got, present := days[day]
		switch {
		case !present:
			t.Errorf("%s %s: no bucket", name, day)
		case want == nil && got != nil:
			t.Errorf("%s %s = %v, want NULL (a row without the count is not a count of 0)", name, day, *got)
		case want != nil && (got == nil || *got != *want):
			t.Errorf("%s %s = %v, want %v", name, day, deref(got), *want)
		}
	}
	n := func(v float64) *float64 { return &v }

	for _, tc := range []struct {
		measure              model.MeasureInput
		teamA1, teamB1, org1 *float64
		teamA2, teamB2, org2 *float64
	}{
		{"PIPELINE_COMPLETED_RUNS", n(19), n(5), n(26), n(2), n(3), n(5)},
		{"PIPELINE_CANCELLED_RUNS", n(4), n(2), n(6), n(0), n(1), n(1)},
		{"PIPELINE_SKIPPED_RUNS", n(4), nil, nil, n(1), n(0), n(1)},
		{"PIPELINE_UNFINISHED_RUNS", n(6), nil, nil, n(0), n(2), n(2)},
		{"PIPELINE_UNFINISHED_STALE_RUNS", n(2), nil, nil, n(0), n(1), n(1)},
	} {
		teams, org := series(tc.measure)
		name := string(tc.measure)
		check(name+" team-a", teams["team-a"], day1, tc.teamA1)
		check(name+" team-b", teams["team-b"], day1, tc.teamB1)
		check(name+" ORG", org, day1, tc.org1)
		check(name+" team-a", teams["team-a"], day2, tc.teamA2)
		check(name+" team-b", teams["team-b"], day2, tc.teamB2)
		check(name+" ORG", org, day2, tc.org2)
	}

	// The breakdown reads the same sum: over the whole window team-a has 5 skipped runs and team-b holds a row without
	// the count.
	measure, err := measureFromInput("PIPELINE_SKIPPED_RUNS")
	if err != nil {
		t.Fatal(err)
	}
	q, err := CompileBreakdown(BreakdownRequest{Dimension: DimensionTeam, Measure: measure, StartDate: mustDate(t, "2026-01-01"), EndDate: mustDate(t, "2026-01-07"), TopN: 10}, orgID, 120, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	bd, err := ExecuteBreakdown(ctx, client, orgID, q, "team", "pipeline_skipped_runs")
	if err != nil {
		t.Fatal(err)
	}
	items := map[string]*float64{}
	for _, item := range bd.Items {
		items[item.Key] = item.Value
	}
	check("breakdown PIPELINE_SKIPPED_RUNS team-a", items, "team-a", n(5))
	check("breakdown PIPELINE_SKIPPED_RUNS team-b", items, "team-b", nil)
}
