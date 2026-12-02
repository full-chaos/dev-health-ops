//go:build integration

package investmentexplain

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/analytics"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqldate"
)

// TestInvestmentPageTeamScopeCoverageWeighsEveryRowByItsOwnerShare pins the owner-share weight of the coverage by value.
// Coverage is a ratio, so a fixture whose rows are all owned at one share reads the same with or without the weight.
// Here one unit touches three repositories with different shares, so the weight moves the ratio:
//
//   - repo-x: team-main 0.6, team-co 0.4; allocation 0.4, direct evidence.
//   - repo-y: team-co 1.0; allocation 0.4, team fallback.
//   - repo-u: no owner; allocation 0.2, direct evidence.
//
// Under team-co the weights are 0.4 x 0.4, 0.4 x 1.0 and 0.2 x 0, so the direct share is 0.16 / 0.56 and the
// fallback share 0.40 / 0.56. Without the weight they would read 0.6 and 0.4.
func TestInvestmentPageTeamScopeCoverageWeighsEveryRowByItsOwnerShare(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, client := newInvestmentExplainTestClickHouse(ctx, t)

	const org = "investmentexplain-coverage-share-org"
	synced := time.Date(2026, 9, 1, 5, 0, 0, 0, time.UTC)
	computed := time.Date(2026, 9, 3, 6, 0, 0, 0, time.UTC)
	day := time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC)
	ownedFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	type owner struct {
		team  string
		share float64
	}
	repos := []struct {
		name   string
		effort float64
		source string
		owners []owner
	}{
		{"acme/repo-x", 40, "own_edges", []owner{{"team-main", 0.6}, {"team-co", 0.4}}},
		{"acme/repo-y", 40, "team:team-co", []owner{{"team-co", 1.0}}},
		{"acme/repo-u", 20, "own_edges", nil},
	}
	var firstRepo uuid.UUID
	for i, repo := range repos {
		id := uuid.New()
		if i == 0 {
			firstRepo = id
		}
		if err := admin.Exec(ctx, `INSERT INTO repos (id, repo, provider, org_id, created_at, last_synced) VALUES (?, ?, 'github', ?, ?, ?)`,
			id, repo.name, org, synced, synced); err != nil {
			t.Fatalf("seed repo %s: %v", repo.name, err)
		}
		if err := admin.Exec(ctx, `INSERT INTO work_unit_repo_effort (work_unit_id, repo_id, effort_metric, effort_value, allocation_weight, allocation_source, repo_source, categorization_run_id, computed_at, org_id)
			VALUES ('wu-share', ?, 'churn_loc', ?, ?, 'pr_refs', ?, 'run-1', ?, ?)`,
			id, repo.effort, repo.effort/100, repo.source, computed, org); err != nil {
			t.Fatalf("seed allocation %s: %v", repo.name, err)
		}
		for _, o := range repo.owners {
			if err := admin.Exec(ctx, `INSERT INTO team_repo_ownership (org_id, provider, team_id, repo_id, repo_full_name, match_type, source, is_primary, specificity, priority, valid_from, valid_to, updated_at, share)
				VALUES (?, 'github', ?, ?, ?, 'exact', 'inferred', 1, 0, 0, ?, NULL, ?, ?)`,
				org, o.team, id, repo.name, ownedFrom, ownedFrom, o.share); err != nil {
				t.Fatalf("seed ownership %s/%s: %v", repo.name, o.team, err)
			}
		}
	}
	if err := admin.Exec(ctx, `INSERT INTO work_unit_investments (work_unit_id, from_ts, to_ts, repo_id, provider, effort_metric, effort_value, theme_distribution_json, subcategory_distribution_json, structural_evidence_json, evidence_quality, evidence_quality_band, categorization_status, categorization_errors_json, categorization_model_version, categorization_input_hash, categorization_run_id, computed_at, org_id)
		VALUES ('wu-share', ?, ?, ?, 'github', 'churn_loc', 100, map('maintenance', 1.0), map('maintenance.debt', 1.0), '{}', 0.7, 'moderate', 'ok', '{}', 'v1', 'hash', 'run-1', ?, ?)`,
		day, day.Add(10*time.Hour), firstRepo, computed, org); err != nil {
		t.Fatalf("seed work unit: %v", err)
	}

	useInvestment := true
	out, err := analytics.Resolve(ctx, client, org, model.AnalyticsRequestInput{
		UseInvestment: &useInvestment,
		Filters:       &model.FilterInput{Scope: &model.ScopeFilterInput{Level: model.ScopeLevelInputTeam, Ids: []string{"team-co"}}},
		Sankey: &model.SankeyRequestInput{
			Path: []model.DimensionInput{model.DimensionInputTheme, model.DimensionInputRepo}, Measure: model.MeasureInputCount,
			DateRange: &model.DateRangeInput{StartDate: graphqldate.New(day.AddDate(0, 0, -1)), EndDate: graphqldate.New(day.AddDate(0, 0, 3))},
			MaxNodes:  30, MaxEdges: 60,
		},
	})
	if err != nil || out.Sankey == nil || out.Sankey.Coverage == nil {
		t.Fatalf("sankey coverage: %v %+v", err, out)
	}
	cov := out.Sankey.Coverage
	if cov.DirectRepoCoverage == nil || cov.TeamFallbackRepoCoverage == nil {
		t.Fatalf("coverage split not served: %+v", cov)
	}
	near := func(what string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-3 {
			t.Errorf("%s = %v, want %v", what, got, want)
		}
	}
	near("team-co direct repository coverage", *cov.DirectRepoCoverage, 0.16/0.56)
	near("team-co team-fallback repository coverage", *cov.TeamFallbackRepoCoverage, 0.40/0.56)
	near("team-co repository coverage", cov.RepoCoverage, 1)
}
