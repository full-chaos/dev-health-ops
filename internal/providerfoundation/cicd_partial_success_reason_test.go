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
