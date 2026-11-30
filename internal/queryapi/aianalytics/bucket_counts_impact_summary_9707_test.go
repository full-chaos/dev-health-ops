package aianalytics

import (
	"context"
	"testing"
)

// CHAOS-9707: the writer stores the whole group's ai_assisted_prs,
// agent_created_prs, human_prs and unknown_prs on EVERY bucket row of the group
// (CHAOS-9676). This drives ImpactSummary itself with rows in that shape, so a
// resolver that adds those stored columns over the rows again (the pre-fix read)
// fails here, not only in the helper's own test.
func TestImpactSummaryCountsEachBucketOnceFromWriterShapedRows(t *testing.T) {
	// Two groups (team, repository, day). Each carries 2 AI-assisted, 1
	// agent-created, 3 human and 0 unknown pull requests, on four bucket rows
	// that each repeat those group counts.
	var daily []map[string]any
	for _, group := range []struct{ team, repo string }{
		{"team-a", "11111111-1111-1111-1111-111111111111"},
		{"team-b", "22222222-2222-2222-2222-222222222222"},
	} {
		for _, bucket := range []struct {
			name string
			prs  float64
		}{{"ai_assisted", 2}, {"agent_created", 1}, {"human", 3}, {"unknown", 0}} {
			daily = append(daily, map[string]any{
				"team_id": group.team, "repo_id": group.repo, "day": "2026-08-01", "attribution_bucket": bucket.name,
				"prs_total": bucket.prs, "prs_merged": 0.0,
				"ai_assisted_prs": 2.0, "agent_created_prs": 1.0, "human_prs": 3.0, "unknown_prs": 0.0,
				"rework_prs": 0.0, "followup_commits_count": 0.0, "revert_prs": 0.0, "incidents_count": 0.0, "test_gap_prs": 0.0,
				"leverage_prs_component": 0.0,
				"computed_at":            "2026-09-01T12:00:00.123000+00:00",
			})
		}
	}
	client := &fixtureClient{c: oracleCase{Name: "writer-shaped"}, ds: dataset{Daily: daily}}

	got, err := ImpactSummary(context.Background(), client, "org-1", oracleRange, nil)
	if err != nil {
		t.Fatal(err)
	}

	for name, c := range map[string]struct{ got, want float64 }{
		"ai-assisted":   {got.AiAssistedPrs, 4},
		"agent-created": {got.AgentCreatedPrs, 2},
		"human":         {got.HumanPrs, 6},
		"unknown":       {got.UnknownPrs, 0},
		"total":         {got.TotalPrs, 12},
	} {
		if c.got != c.want {
			t.Errorf("%s pull requests = %v, want %v", name, c.got, c.want)
		}
	}
	// Summing the repeated ai_assisted_prs column over the 8 rows reads 16.
	if got.AiAssistedPrs == 16 {
		t.Error("the ai-assisted count equals the planted overcount")
	}
}
