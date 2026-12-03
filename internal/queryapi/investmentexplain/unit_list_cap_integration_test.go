//go:build integration

package investmentexplain

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/chquery"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// CHAOS-9257: the row cap of the work-unit list in a REPOSITORY scope must cut on unit boundaries. The scope reads one row
// per (unit, repository the unit touches in the scope); a cap that orders by the row's own share cuts a unit in two.
//
//	u1: repository A 0.60, repository B 0.40
//	u2: repository A 0.55, repository B 0.45
//	u3: repository A 0.50, repository B 0.50
//
// Six rows in the scope of A and B. Cap 5, ordered by row share, keeps u1/A, u2/A, u3/A, u3/B, u2/B: u1 is split.
func TestWorkUnitListRepositoryScopeCapKeepsWholeUnits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	ch, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start ClickHouse: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close(context.Background()) })
	chschema.Apply(ctx, t, ch)
	options, err := stdclickhouse.ParseDSN(ch.URI)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := stdclickhouse.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client, err := chquery.NewProductionClient(ch.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	const org = "org-9257"
	const repoA, repoB = "92570001-9257-4257-8257-925792579257", "92570002-9257-4257-8257-925792579257"
	at := time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC)
	exec := func(statement string, args ...any) {
		t.Helper()
		if err := conn.Exec(ctx, statement, args...); err != nil {
			t.Fatalf("seed: %v\n%s", err, statement)
		}
	}
	for _, r := range [][2]string{{repoA, "acme/a"}, {repoB, "acme/b"}} {
		exec(`INSERT INTO repos (id, repo, provider, org_id, created_at, last_synced) VALUES (?, ?, 'github', ?, ?, ?)`, r[0], r[1], org, at, at)
	}
	raw, _ := json.Marshal(map[string]any{"issues": []string{}, "prs": []string{}, "commits": []string{}, "edges": []string{}})
	unit := func(id string, shareA float64) {
		exec(`INSERT INTO work_unit_investments (work_unit_id, from_ts, to_ts, repo_id, effort_metric, effort_value, theme_distribution_json, subcategory_distribution_json, structural_evidence_json, evidence_quality, evidence_quality_band, categorization_status, categorization_model_version, categorization_run_id, computed_at, org_id)
VALUES (?, ?, ?, ?, 'churn_loc', 100, ?, ?, ?, 0.8, 'high', 'ok', 'jev-test', 'run-1', ?, ?)`, id, at.Add(-24*time.Hour), at, repoA,
			map[string]float64{"feature_delivery": 1}, map[string]float64{"feature_delivery.roadmap": 1}, string(raw), at.Add(time.Hour), org)
		for repo, share := range map[string]float64{repoA: shareA, repoB: 1 - shareA} {
			exec(`INSERT INTO work_unit_repo_effort (work_unit_id, repo_id, effort_metric, effort_value, allocation_weight, allocation_source, categorization_run_id, computed_at, org_id) VALUES (?, ?, 'churn_loc', ?, ?, 'pr_refs', 'run-1', ?, ?)`, id, repo, share*100, share, at.Add(time.Hour), org)
		}
	}
	unit("u1", 0.60)
	unit("u2", 0.55)
	unit("u3", 0.50)

	reader, err := NewReader(client)
	if err != nil {
		t.Fatal(err)
	}
	read := func(limit int) map[string]int {
		t.Helper()
		rows, err := reader.FetchWorkUnitInvestments(ctx, WorkUnitInvestmentsFilter{
			OrgID: org, StartTS: at.AddDate(0, 0, -3), EndTS: at.AddDate(0, 0, 3), RepoIDs: []string{repoA, repoB}, Limit: limit,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) > limit {
			t.Errorf("limit %d: %d rows, want at most the cap", limit, len(rows))
		}
		perUnit := map[string]int{}
		for _, row := range rows {
			perUnit[row.WorkUnitID]++
		}
		return perUnit
	}

	// Under the cap: every unit whole, all six rows.
	whole := read(100)
	if len(whole) != 3 || whole["u1"] != 2 || whole["u2"] != 2 || whole["u3"] != 2 {
		t.Errorf("under the cap: rows per unit = %v, want 2 rows for each of u1, u2, u3", whole)
	}

	// Over the cap: a unit is in whole or not at all.
	for _, limit := range []int{5, 3} {
		for id, n := range read(limit) {
			if n != 2 {
				t.Errorf("cap %d: unit %s has %d of its 2 rows in the list, want the unit whole or left out", limit, id, n)
			}
		}
	}
}
