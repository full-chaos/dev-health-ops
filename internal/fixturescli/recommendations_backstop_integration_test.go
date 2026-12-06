//go:build integration

package fixturescli

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
)

// backstopRig is one job database and one ClickHouse sink for a backstop cell, and the org it loads.
type backstopRig struct {
	pool        *pgxpool.Pool
	sink        string
	backstopDSN string
	org         string
	env         map[string]string
}

// newBackstopRig starts the databases and restores generateClock when the cell ends: each load of the
// cell sets it to one constant instant, since a load reads it several times (LoadWorld and the backstop).
func newBackstopRig(t *testing.T) *backstopRig {
	t.Helper()
	ctx := context.Background()
	prior := jobsContractRoot
	jobsContractRoot = "../../contracts/jobs/v1"
	t.Cleanup(func() { jobsContractRoot = prior })
	priorClock := generateClock
	t.Cleanup(func() { generateClock = priorClock })

	instance := pgschema.Start(ctx, t)
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	ch := startClickHouse(t)
	stopMerges(t, ch.httpDSN)
	const org = "99999999-8888-4777-8666-555555555556"
	return &backstopRig{pool: pool, sink: ch.instance.URI, backstopDSN: instance.URI, org: org, env: map[string]string{"ORG_ID": org}}
}

// runs counts the org's recommendations runs.
func (r *backstopRig) runs(t *testing.T) int {
	t.Helper()
	var count int
	if err := r.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM public.remaining_metric_runs WHERE org_id = $1 AND family = 'recommendations'`, r.org).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

// backstopLoad runs one load with --backstop-database at the instant at and returns what the backstop did.
func (r *backstopRig) backstopLoad(t *testing.T, at time.Time) RecommendationsBackstopResult {
	t.Helper()
	generateClock = func() time.Time { return at }
	code, stdout, stderr := runGenerateVerb(t, r.env, acrArgs(r.sink, "--allow-mixed-org", "--backstop-database", r.backstopDSN)...)
	if code != cli.ExitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	var result struct {
		Backstop RecommendationsBackstopResult `json:"recommendations_backstop"`
	}
	if err := json.Unmarshal([]byte(stdout), &result); err != nil {
		t.Fatalf("summary %q: %v", stdout, err)
	}
	if result.Backstop.RunID == "" {
		t.Fatalf("no run id in %q", stdout)
	}
	return result.Backstop
}

// backstopDay is the day the backstop of a load at the instant at covers: its UTC day minus one.
func backstopDay(at time.Time) string {
	return at.UTC().Truncate(24*time.Hour).AddDate(0, 0, -1).Format("2006-01-02")
}

// The fixtures load with --backstop-database starts the same recommendations run the nightly
// schedule and the operator verb start (all teams, window 14), once per day for the org, and a
// load without the flag starts none. All three loads run at one instant, so they share one day.
func TestGenerateVerbStartsTheRecommendationsBackstop(t *testing.T) {
	rig := newBackstopRig(t)
	at := time.Now().UTC().Truncate(24 * time.Hour).Add(-time.Second)

	generateClock = func() time.Time { return at }
	code, _, stderr := runGenerateVerb(t, rig.env, acrArgs(rig.sink)...)
	if code != cli.ExitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if got := rig.runs(t); got != 0 {
		t.Fatalf("a load without --backstop-database started %d recommendations runs", got)
	}

	var statuses []string
	for range 2 {
		result := rig.backstopLoad(t, at)
		if want := backstopDay(at); result.Day != want {
			t.Fatalf("backstop day = %s, want %s (the load's UTC day minus one)", result.Day, want)
		}
		statuses = append(statuses, result.Status)
	}
	if statuses[0] != "started" || statuses[1] == "started" {
		t.Fatalf("statuses = %v, want the first load to start the run and the second not to start another", statuses)
	}
	if got := rig.runs(t); got != 1 {
		t.Fatalf("recommendations runs = %d, want 1", got)
	}
	var window, partitions int
	if err := rig.pool.QueryRow(context.Background(), `
SELECT count(*), coalesce(max((p.scope->>'window')::int), 0)
FROM public.remaining_metric_partitions p JOIN public.remaining_metric_runs r ON r.id = p.run_id
WHERE r.org_id = $1 AND r.family = 'recommendations' AND p.scope->>'team_id' IS NULL`, rig.org).Scan(&partitions, &window); err != nil {
		t.Fatal(err)
	}
	if partitions != 1 || window != recommendationsWindowDays {
		t.Fatalf("partitions = %d, window = %d, want one all-teams partition with window %d", partitions, window, recommendationsWindowDays)
	}
}

// Two loads on either side of 00:00Z cover two consecutive days: each starts its own run.
func TestGenerateVerbBackstopStartsOneRunPerDay(t *testing.T) {
	rig := newBackstopRig(t)
	midnight := time.Now().UTC().Truncate(24 * time.Hour)
	before, after := midnight.Add(-time.Second), midnight.Add(time.Second)

	first := rig.backstopLoad(t, before)
	second := rig.backstopLoad(t, after)
	wantFirst, wantSecond := midnight.AddDate(0, 0, -2).Format("2006-01-02"), midnight.AddDate(0, 0, -1).Format("2006-01-02")
	if got, want := first.Status+" "+first.Day+" "+second.Status+" "+second.Day, "started "+wantFirst+" started "+wantSecond; got != want {
		t.Fatalf("loads at %s and %s: %s, want %s", before.Format(time.RFC3339), after.Format(time.RFC3339), got, want)
	}
	if got := rig.runs(t); got != 2 {
		t.Fatalf("recommendations runs = %d, want 2 (one per day)", got)
	}
}
