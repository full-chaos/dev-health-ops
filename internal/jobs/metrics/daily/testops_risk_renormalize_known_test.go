package daily

import (
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/testops"
)

// Weights: pipeline 0.4, tests 0.3, coverage 0.2, flake 0.1. An unknown factor is left out and the
// other weights are renormalized over the known ones.
func TestReleaseConfidenceUnknownFactorIsLeftOutAndRenormalized(t *testing.T) {
	repo := uuid.MustParse("00000000-0000-4000-8000-0000000000b1")
	day := unknownCoverageDay()
	knownPipe := &testops.PipelineMetric{RepoID: repo, SuccessCount: 3, FailureCount: 1, OrgID: "org"}
	unknownPipe := &testops.PipelineMetric{RepoID: repo, OrgID: "org"}
	knownTest := &testops.TestMetric{RepoID: repo, PassedCount: 9, FailedCount: 1, DistinctCases: 10, OrgID: "org"}
	unknownPassTest := &testops.TestMetric{RepoID: repo, DistinctCases: 10, OrgID: "org"}
	unknownFlakeTest := &testops.TestMetric{RepoID: repo, PassedCount: 9, FailedCount: 1, OrgID: "org"}
	cells := []struct {
		name      string
		pipe      *testops.PipelineMetric
		test      *testops.TestMetric
		wantScore float64
	}{
		// known: tests 0.27, coverage 0.1, flake 0.1 = 0.47 over 0.6
		{"unknown pipeline", unknownPipe, knownTest, 0.7833},
		// known: pipeline 0.3, coverage 0.1, flake 0.1 = 0.5 over 0.7
		{"unknown tests", knownPipe, unknownPassTest, 0.7143},
		// known: pipeline 0.3, tests 0.27, coverage 0.1 = 0.67 over 0.9
		{"unknown flake", knownPipe, unknownFlakeTest, 0.7444},
	}
	for _, cell := range cells {
		row := computeReleaseConfidence(repo, day, cell.pipe, cell.test, coverageAt(repo, 50), day)
		if row == nil || !approx(row.ConfidenceScore, cell.wantScore) {
			t.Errorf("%s: row=%+v want score %v", cell.name, row, cell.wantScore)
		}
	}
}

// Every factor unknown keeps today's answer: a row with score 0 (never null, never renormalized by 0).
func TestReleaseConfidenceAllFactorsUnknownScoreIsZero(t *testing.T) {
	repo := uuid.MustParse("00000000-0000-4000-8000-0000000000b1")
	day := unknownCoverageDay()
	pipe := &testops.PipelineMetric{RepoID: repo, OrgID: "org"}
	test := &testops.TestMetric{RepoID: repo, OrgID: "org"}
	row := computeReleaseConfidence(repo, day, pipe, test, nil, day)
	if row == nil || row.ConfidenceScore != 0 || row.PipelineSuccessFactor != 0 || row.TestPassFactor != 0 || row.CoverageFactor != 0 {
		t.Errorf("all unknown: %+v want score 0 and zero factors", row)
	}
}
