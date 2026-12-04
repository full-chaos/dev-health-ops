package repouser

import (
	"context"
	"strings"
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

// A window whose churned lines each sit on a file one commit touched has a
// measured ratio of 0: it stays 0, not unknown.
func TestReworkChurnRatioKeepsAMeasuredZero(t *testing.T) {
	at := time.Date(2026, 7, 20, 9, 0, 0, 0, time.UTC)
	stats := []CommitStatRow{
		{RepoID: repoA, CommitHash: "c1", CommitterWhen: at, FilePath: "a.py", Additions: 3, Deletions: 1},
		{RepoID: repoA, CommitHash: "c2", CommitterWhen: at, FilePath: "b.py", Additions: 2},
		{RepoID: repoA, CommitHash: "c3", CommitterWhen: at, FilePath: "c.bin"},
	}
	ratio := ReworkChurnRatio(repoA, stats)
	if ratio == nil || *ratio != 0 {
		t.Fatalf("ReworkChurnRatio = %v, want a measured 0", ratio)
	}

	commits := []CommitStatRow{{RepoID: repoA, CommitHash: "c1", AuthorEmail: "alice@example.com", CommitterWhen: at}}
	result := Compute(day, commits, nil, nil, at, DefaultNormalizeIdentity, 1000,
		nil, map[uuid.UUID]float64{repoA: *ratio}, nil, nil, nil)
	if len(result.RepoMetrics) != 1 {
		t.Fatalf("%d repo rows, want 1", len(result.RepoMetrics))
	}
	if got := result.RepoMetrics[0].ReworkChurnRatio30d; got == nil || *got != 0 {
		t.Errorf("ReworkChurnRatio30d = %v, want a measured 0", got)
	}
}

// The writer appends an unknown ratio as a nil *float64 (NULL in the Nullable
// column) and a measured one as its value.
func TestWriteRepoMetricsStoresAnUnknownReworkChurnRatioAsNull(t *testing.T) {
	conn := &orgIDRecordingConn{}
	writer, err := NewWriter(conn)
	if err != nil {
		t.Fatal(err)
	}
	measured := 0.25
	now := time.Date(2026, 7, 21, 0, 0, 0, 0, time.UTC)
	result := Result{RepoMetrics: []RepoMetric{
		{RepoID: repoA, Day: day, ComputedAt: now},
		{RepoID: repoB, Day: day, ComputedAt: now, ReworkChurnRatio30d: &measured},
	}}
	if _, _, _, err := writer.WriteResult(context.Background(), result, "00000000-0000-4000-8000-0000000000c1"); err != nil {
		t.Fatal(err)
	}
	if conn.repoBatch == nil || len(conn.repoBatch.appended) != 2 {
		t.Fatalf("repo_metrics_daily: want 2 appended rows, got %v", conn.repoBatch)
	}
	open, close := strings.Index(conn.repoQuery, "("), strings.Index(conn.repoQuery, ")")
	index := -1
	for i, name := range strings.Split(conn.repoQuery[open+1:close], ",") {
		if strings.TrimSpace(name) == "rework_churn_ratio_30d" {
			index = i
		}
	}
	if index < 0 {
		t.Fatalf("rework_churn_ratio_30d is not in the insert column list: %s", conn.repoQuery)
	}
	unknown, ok := conn.repoBatch.appended[0][index].(*float64)
	if !ok || unknown != nil {
		t.Errorf("unknown ratio appended as %#v, want a nil *float64 (NULL)", conn.repoBatch.appended[0][index])
	}
	value, ok := conn.repoBatch.appended[1][index].(*float64)
	if !ok || value == nil || *value != measured {
		t.Errorf("measured ratio appended as %#v, want *float64 %v", conn.repoBatch.appended[1][index], measured)
	}
}
