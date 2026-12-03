package daily

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/testops"
)

// CHAOS-14847: a test row that measured report completeness names its runs in factors_json; a row that did not has no key
// (absent = not measured, never 0).
func TestReleaseConfidenceFactorsNameReportRuns(t *testing.T) {
	day := time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
	repo := uuid.New()
	test := measuredTest(repo)
	test.ReportRuns = &testops.ReportRunCounts{Runs: 3, Partial: 1, Unmarked: 1}
	row := computeReleaseConfidence(repo, day, unmeasuredPipe(repo), test, nil, day)
	if row == nil {
		t.Fatal("nil row")
	}
	const want = `"report_runs": 3, "partial_report_runs": 1, "unmarked_report_runs": 1}`
	if !strings.HasSuffix(row.FactorsJSON, want) {
		t.Errorf("factors_json does not end with the three run counts: %s", row.FactorsJSON)
	}
}

func TestReleaseConfidenceFactorsLeaveReportRunsOutWhenNotMeasured(t *testing.T) {
	day := time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC)
	repo := uuid.New()
	for name, test := range map[string]*testops.TestMetric{"no test row": nil, "no counts": measuredTest(repo)} {
		row := computeReleaseConfidence(repo, day, unmeasuredPipe(repo), test, nil, day)
		if row == nil {
			t.Fatalf("%s: nil row", name)
		}
		if strings.Contains(row.FactorsJSON, "report_runs") {
			t.Errorf("%s: factors_json names report runs it did not measure: %s", name, row.FactorsJSON)
		}
	}
}
