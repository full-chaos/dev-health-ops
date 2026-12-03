package analytics

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// The pipeline run counts are sums over the newest daily row of each repository-day of testops_pipeline_metrics_daily.
// A count that a row stored before migration 155 does not carry makes its whole group NULL, never 0. The ORG series is
// the same sum, with no divide.
var pipelineRunCountSumsByInput = map[model.MeasureInput]string{
	"PIPELINE_COMPLETED_RUNS":        "SUM(success_count) + SUM(failure_count)",
	"PIPELINE_CANCELLED_RUNS":        "SUM(cancelled_count)",
	"PIPELINE_SKIPPED_RUNS":          "if(countIf(skipped_count IS NULL) > 0, NULL, SUM(skipped_count))",
	"PIPELINE_UNFINISHED_RUNS":       "if(countIf(unfinished_count IS NULL) > 0, NULL, SUM(unfinished_count))",
	"PIPELINE_UNFINISHED_STALE_RUNS": "if(countIf(unfinished_stale_count IS NULL) > 0, NULL, SUM(unfinished_stale_count))",
}

func TestPipelineRunCountMeasuresCompileToNullAwareSums(t *testing.T) {
	for input, sum := range pipelineRunCountSumsByInput {
		req, err := TimeseriesRequestFromInput(tsInput(model.DimensionInputTeam, input))
		if err != nil {
			t.Errorf("%s: %v", input, err)
			continue
		}
		want, err := exactSums(sum)
		if err != nil {
			t.Fatal(err)
		}
		q, err := CompileTimeseries(req, "org", 30, false, nil)
		if err != nil {
			t.Errorf("%s: %v", input, err)
			continue
		}
		if !strings.Contains(q.sql, "toFloat64("+want+") AS value") {
			t.Errorf("%s: the series value is not the sum %s:\n%s", input, sum, q.sql)
		}
		if !strings.Contains(q.sql, "FROM testops_pipeline_metrics_daily") || !strings.Contains(q.sql, "LIMIT 1 BY org_id, repo_id, day") {
			t.Errorf("%s: the series does not read the newest pipeline daily row of each repository-day:\n%s", input, q.sql)
		}
		org, ok, err := CompileOrgTimeseries(req, "org", 30, false, nil)
		if err != nil || !ok {
			t.Errorf("%s: no ORG series (ok=%v, err=%v)", input, ok, err)
			continue
		}
		if !strings.Contains(org.sql, "toFloat64("+want+") AS numerator") {
			t.Errorf("%s: the ORG value is not the same sum %s:\n%s", input, sum, org.sql)
		}
		if _, _, _, rate := orgRateTerms(req.Measure); rate {
			t.Errorf("%s: a run count is divided like a rate", input)
		}
	}
}
