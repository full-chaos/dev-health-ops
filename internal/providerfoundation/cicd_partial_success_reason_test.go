package providerfoundation

import (
	"bytes"
	"strings"
	"testing"
)

// CHAOS-14927: a unit whose only incomplete evidence is a run_reports aggregate_mismatch advances its watermark, so it is a
// partial success. Its reason must keep its own label instead of collapsing to "other".
func TestCicdPartialSuccessReasonLabelKeepsAggregateMismatch(t *testing.T) {
	t.Parallel()
	if got := MetricCicdPartialSuccessReasonLabel("aggregate_mismatch"); got != "aggregate_mismatch" {
		t.Fatalf("label %q, want aggregate_mismatch", got)
	}
	metrics := NewMetrics()
	metrics.RecordCicdPartialSuccess("aggregate_mismatch")
	var rendered bytes.Buffer
	if err := metrics.WritePrometheus(&rendered); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rendered.String(), `dev_health_cicd_partial_success_total{reason="aggregate_mismatch"} 1`) {
		t.Fatalf("want the aggregate_mismatch reason counted in:\n%s", rendered.String())
	}
}

// CHAOS-15031: a unit whose only incomplete evidence is a run_artifacts per_run_page_budget stop advances its watermark, so it is
// a partial success. Its reason keeps its own label instead of collapsing to "other".
func TestCicdPartialSuccessReasonLabelKeepsPerRunPageBudget(t *testing.T) {
	t.Parallel()
	if got := MetricCicdPartialSuccessReasonLabel("per_run_page_budget"); got != "per_run_page_budget" {
		t.Fatalf("label %q, want per_run_page_budget", got)
	}
}
