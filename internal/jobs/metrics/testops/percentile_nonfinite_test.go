package testops

import (
	"math"
	"testing"

	"github.com/google/uuid"
)

func TestPercentileDropsNonFinite(t *testing.T) {
	mixed := []float64{math.Inf(1), 8, math.NaN(), 2, math.Inf(-1)}
	allNonFinite := []float64{math.Inf(1), math.NaN(), math.Inf(-1)}
	// The median of [2, 8] is 5.
	if got := percentile(mixed, 50); got != 5 {
		t.Errorf("mixed input: got %v, want 5", got)
	}
	if got := percentile(allNonFinite, 50); got != 0 {
		t.Errorf("all-non-finite input: got %v, want 0", got)
	}
}

func TestMedianDropsNonFinite(t *testing.T) {
	mixed := []float64{math.Inf(1), 8, math.NaN(), 2, math.Inf(-1)}
	allNonFinite := []float64{math.Inf(1), math.NaN(), math.Inf(-1)}
	// The median of [2, 8] is 5.
	if got := median(mixed); got != 5 {
		t.Errorf("mixed input: got %v, want 5", got)
	}
	if got := median(allNonFinite); got != 0 {
		t.Errorf("all-non-finite input: got %v, want 0", got)
	}
}

func TestPipelinePercentilesRequireFiniteSamples(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seconds float64
		present bool
	}{
		{name: "infinite", seconds: math.Inf(1)},
		{name: "nan", seconds: math.NaN()},
		{name: "measured zero", present: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []PipelineRunRow{{
				Status:          strPtr("failed"),
				DurationSeconds: &tc.seconds,
				QueueSeconds:    &tc.seconds,
			}}
			metrics := ComputePipelineMetrics(uuid.Nil, rows, "", nil)
			if len(metrics) != 1 {
				t.Fatalf("got %d pipeline groups, want 1", len(metrics))
			}
			metric := metrics[0]
			for _, field := range []struct {
				name  string
				value *float64
			}{
				{"MedianDurationSeconds", metric.MedianDurationSeconds},
				{"P95DurationSeconds", metric.P95DurationSeconds},
				{"P95QueueSeconds", metric.P95QueueSeconds},
			} {
				assertOptionalMeasuredZero(t, field.name, field.value, tc.present)
			}
		})
	}
}

func TestSuitePercentilesRequireFiniteSamples(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seconds float64
		present bool
	}{
		{name: "infinite", seconds: math.Inf(1)},
		{name: "nan", seconds: math.NaN()},
		{name: "measured zero", present: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metrics := ComputeTestMetrics(uuid.Nil, []SuiteRow{{DurationSeconds: &tc.seconds}}, nil, nil, "", nil)
			if len(metrics) != 1 {
				t.Fatalf("got %d test groups, want 1", len(metrics))
			}
			assertOptionalMeasuredZero(t, "SuiteDurationP50Seconds", metrics[0].SuiteDurationP50Seconds, tc.present)
			assertOptionalMeasuredZero(t, "SuiteDurationP95Seconds", metrics[0].SuiteDurationP95Seconds, tc.present)
		})
	}
}

func assertOptionalMeasuredZero(t *testing.T, name string, value *float64, present bool) {
	t.Helper()
	if !present {
		if value != nil {
			t.Errorf("%s = %v, want nil", name, *value)
		}
		return
	}
	if value == nil {
		t.Errorf("%s = nil, want measured zero", name)
	} else if *value != 0 {
		t.Errorf("%s = %v, want measured zero", name, *value)
	}
}
