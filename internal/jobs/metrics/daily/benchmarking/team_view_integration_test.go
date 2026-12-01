//go:build integration

package benchmarking

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/rowview"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// The team series of the two work-item benchmark metrics read each team's own view of work_item_metrics_daily
// (CHAOS-14773): the team row, else the org row, else the legacy row, live first. A co-owner team has only team rows, so
// the org form gave it no series. The global series keeps the org form.

const (
	teamViewOrgOne = "org-14773-1"
	teamViewOrgTwo = "org-14773-2"
)

type teamViewEnv struct {
	ctx    context.Context
	conn   stdclickhouse.Conn
	days   []time.Time
	stamp  time.Time
	loader func(org string) *ClickHouseLoader
}

func startTeamViewEnv(t *testing.T) *teamViewEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)
	ch, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start ClickHouse test dependency: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close(context.Background()) })
	chschema.Apply(ctx, t, ch)
	options, err := stdclickhouse.ParseDSN(ch.URI)
	if err != nil {
		t.Fatalf("parse ClickHouse DSN: %v", err)
	}
	conn, err := stdclickhouse.Open(options)
	if err != nil {
		t.Fatalf("open ClickHouse connection: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	env := &teamViewEnv{ctx: ctx, conn: conn, stamp: time.Date(2026, 8, 10, 1, 0, 0, 0, time.UTC)}
	for i := 0; i < 3; i++ {
		env.days = append(env.days, time.Date(2026, 8, 1+i, 0, 0, 0, 0, time.UTC))
	}
	env.loader = func(org string) *ClickHouseLoader {
		loader, err := NewClickHouseLoader(conn, org)
		if err != nil {
			t.Fatal(err)
		}
		return loader
	}
	return env
}

// plant writes one row of each day. cycle is the stored cycle_time_p50_hours (NULL for a negative value); bugs and items
// are the new bugs and new items counts; completed is items_completed.
func (env *teamViewEnv) plant(t *testing.T, org, team, view string, cycle float64, bugs, items, completed int) {
	t.Helper()
	for _, day := range env.days {
		var cycleValue *float64
		if cycle >= 0 {
			cycleValue = &cycle
		}
		err := env.conn.Exec(env.ctx, `INSERT INTO work_item_metrics_daily
			(day, provider, work_scope_id, team_id, team_name, items_completed, new_bugs_count, new_items_count,
			 cycle_time_p50_hours, computed_at, org_id, row_view) VALUES (?, 'jira', 'S1', ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			day, team, team, uint32(completed), uint32(bugs), uint32(items), cycleValue, env.stamp, org, view)
		if err != nil {
			t.Fatalf("plant %s %s %s: %v", org, team, view, err)
		}
	}
}

func (env *teamViewEnv) series(t *testing.T, org, metric, scope string) map[string][]MetricPoint {
	t.Helper()
	got, err := env.loader(org).FetchMetricSeriesByScope(env.ctx, metric, env.days[0], env.days[len(env.days)-1], scope)
	if err != nil {
		t.Fatalf("%s %s %s: %v", org, metric, scope, err)
	}
	return got
}

// wantSeries fails when the series of key is not one point per planted day, all equal to want.
func (env *teamViewEnv) wantSeries(t *testing.T, got map[string][]MetricPoint, key string, want float64) {
	t.Helper()
	points, ok := got[key]
	if !ok || len(points) != len(env.days) {
		t.Errorf("series %s = %v, want %d points of %v", key, points, len(env.days), want)
		return
	}
	for _, point := range points {
		if math.Abs(point.Value-want) > 1e-9 {
			t.Errorf("series %s holds %v on %s, want %v", key, point.Value, point.Day.Format("2006-01-02"), want)
		}
	}
}

// T-A has an org row and a team row; T-B, a co-owner, has team rows only. The series of T-B is its team row's value.
func TestBenchmarkTeamSeriesReadsEachTeamsView(t *testing.T) {
	env := startTeamViewEnv(t)
	env.plant(t, teamViewOrgOne, "T-A", "org", 10, 1, 4, 1)
	env.plant(t, teamViewOrgOne, "T-A", "team", 10, 1, 4, 1)
	env.plant(t, teamViewOrgOne, "T-B", "team", 20, 2, 4, 1)

	cycle := env.series(t, teamViewOrgOne, "cycle_time_hours", ScopeTeam)
	env.wantSeries(t, cycle, "T-A", 10)
	env.wantSeries(t, cycle, "T-B", 20)
	defect := env.series(t, teamViewOrgOne, "defect_intro_rate", ScopeTeam)
	env.wantSeries(t, defect, "T-A", 0.25)
	env.wantSeries(t, defect, "T-B", 0.5)
}

// Another organization's team rows never reach the series. The mutant reads the same team view with no org filter and
// must see them, so the plant can tell the two reads apart.
func TestBenchmarkTeamSeriesNeverMixesTwoOrgs(t *testing.T) {
	env := startTeamViewEnv(t)
	env.plant(t, teamViewOrgOne, "T-A", "org", 10, 1, 4, 1)
	env.plant(t, teamViewOrgOne, "T-B", "team", 20, 2, 4, 1)
	env.plant(t, teamViewOrgTwo, "T-B", "team", 99, 4, 4, 1)
	env.plant(t, teamViewOrgTwo, "T-C", "team", 98, 4, 4, 1)

	got := env.series(t, teamViewOrgOne, "cycle_time_hours", ScopeTeam)
	env.wantSeries(t, got, "T-A", 10)
	env.wantSeries(t, got, "T-B", 20)
	if _, mixed := got["T-C"]; mixed {
		t.Errorf("series T-C of another organization is in the series: %v", got["T-C"])
	}

	mutant := rowview.TeamSource("work_item_metrics_daily", "day >= {from:Date}", rowview.WorkItemMetricsNewestOrder)
	var seen uint64
	if err := env.conn.QueryRow(env.ctx, fmt.Sprintf("SELECT count() FROM %s WHERE org_id = {org:String}", mutant),
		stdclickhouse.Named("from", "2026-08-01"), stdclickhouse.Named("org", teamViewOrgTwo)).Scan(&seen); err != nil {
		t.Fatalf("mutant read: %v", err)
	}
	if seen == 0 {
		t.Error("mutant: the team view with no org filter does not see the other organization, the plant cannot tell")
	}
}

// The global series keeps the org form: a team-only row is no sample of the organization.
func TestBenchmarkGlobalSeriesStaysOnTheOrgView(t *testing.T) {
	env := startTeamViewEnv(t)
	env.plant(t, teamViewOrgOne, "T-A", "org", 10, 1, 4, 1)
	env.plant(t, teamViewOrgOne, "T-A", "team", 10, 1, 4, 1)
	env.plant(t, teamViewOrgOne, "T-B", "team", 20, 2, 4, 1)

	env.wantSeries(t, env.series(t, teamViewOrgOne, "cycle_time_hours", ScopeGlobal), "global", 10)
	env.wantSeries(t, env.series(t, teamViewOrgOne, "defect_intro_rate", ScopeGlobal), "global", 0.25)
}

// Live first, and no team rows: a retracted team row of zeros over a live org row gives the org value, a team with a
// legacy row only gives the legacy value (the series before the team rows exist).
func TestBenchmarkTeamSeriesLiveFirstAndLegacyFallback(t *testing.T) {
	env := startTeamViewEnv(t)
	env.plant(t, teamViewOrgOne, "T-C", "org", 30, 1, 4, 1)
	env.plant(t, teamViewOrgOne, "T-C", "team", -1, 0, 0, 0)
	env.plant(t, teamViewOrgOne, "T-D", "", 40, 1, 4, 1)

	got := env.series(t, teamViewOrgOne, "cycle_time_hours", ScopeTeam)
	env.wantSeries(t, got, "T-C", 30)
	env.wantSeries(t, got, "T-D", 40)
}
