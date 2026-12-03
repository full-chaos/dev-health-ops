package repouser

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// DECLARED DIVERGENCE, CHAOS-9889: Python compute_rework_churn_ratio returned
// 0.0 when the 30-day window held no churned line of the repository; Go gives
// no value (NULL in repo_metrics_daily.rework_churn_ratio_30d). A window with
// no file stats is unknown, not "no rework". The frozen golden holds no such
// repository and is unchanged.
//
// Every value is compared through any so the cell compiles against both the
// old float64 form and the *float64 form.
func TestReworkChurnRatioIsUnknownWithoutFileStats(t *testing.T) {
	unknown := any((*float64)(nil))
	at := time.Date(2026, 7, 20, 9, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		stats []CommitStatRow
	}{
		{"no window rows", nil},
		{"commits with no file path", []CommitStatRow{
			{RepoID: repoA, CommitHash: "c1", CommitterWhen: at},
			{RepoID: repoA, CommitHash: "c2", CommitterWhen: at},
		}},
		{"files with no churned line", []CommitStatRow{
			{RepoID: repoA, CommitHash: "c1", CommitterWhen: at, FilePath: "image.bin"},
			{RepoID: repoA, CommitHash: "c2", CommitterWhen: at, FilePath: "image.bin"},
		}},
		{"stats of another repository only", []CommitStatRow{
			{RepoID: repoB, CommitHash: "d1", CommitterWhen: at, FilePath: "b_only.py", Additions: 4, Deletions: 2},
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := any(ReworkChurnRatio(repoA, c.stats)); got != unknown {
				t.Errorf("ReworkChurnRatio = %#v, want unknown (nil *float64), not a measured value", got)
			}
		})
	}

	t.Run("compute row with no ratio", func(t *testing.T) {
		commits := []CommitStatRow{{
			RepoID: repoA, CommitHash: "c1", AuthorEmail: "alice@example.com", AuthorName: "Alice",
			CommitterWhen: at,
		}}
		for name, byRepo := range map[string]map[uuid.UUID]float64{
			"nil map":     nil,
			"missing key": {repoB: 0.5},
		} {
			result := Compute(day, commits, nil, nil, at, DefaultNormalizeIdentity, 1000,
				nil, byRepo, nil, nil, nil)
			if len(result.RepoMetrics) != 1 {
				t.Fatalf("%s: %d repo rows, want 1", name, len(result.RepoMetrics))
			}
			if got := any(result.RepoMetrics[0].ReworkChurnRatio30d); got != unknown {
				t.Errorf("%s: ReworkChurnRatio30d = %#v, want unknown (nil *float64), not a measured value", name, got)
			}
		}
	})
}
