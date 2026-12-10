package percentileinput

import (
	"maps"
	"math"
	"os"
	"slices"
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

var meterReader = sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(func(sdkmetric.InstrumentKind) metricdata.Temporality {
	return metricdata.DeltaTemporality
}))

func TestMain(m *testing.M) {
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(meterReader)))
	os.Exit(m.Run())
}

func TestDropNonFiniteCountsValuesByKernel(t *testing.T) {
	input := []float64{math.NaN(), 8, math.Inf(-1), 2, math.Inf(1)}
	original := slices.Clone(input)
	if got := DropNonFinite(input, BenchmarkingPercentile); !slices.Equal(got, []float64{8, 2}) {
		t.Errorf("filtered input = %v, want [8 2]", got)
	}
	for i, value := range input {
		if math.Float64bits(value) != math.Float64bits(original[i]) {
			t.Errorf("input[%d] changed from %v to %v", i, original[i], value)
		}
	}
	DropNonFinite([]float64{math.NaN()}, BenchmarkingPercentile)
	DropNonFinite([]float64{math.Inf(1)}, ICFinalizeRank)
	DropNonFinite([]float64{3}, TestopsMedian)

	var data metricdata.ResourceMetrics
	if err := meterReader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "dev_health_percentile_nonfinite_values_dropped_total" {
				continue
			}
			sum, ok := instrument.Data.(metricdata.Sum[int64])
			if !ok || !sum.IsMonotonic {
				t.Fatalf("want a monotonic int64 sum, got %#v", instrument.Data)
			}
			for _, point := range sum.DataPoints {
				label := point.Attributes.ToSlice()
				if len(label) != 1 || label[0].Key != "kernel" {
					t.Fatalf("want only a kernel label, got %v", label)
				}
				counts[label[0].Value.AsString()] = point.Value
			}
		}
	}
	want := map[string]int64{"benchmarking_percentile": 4, "icfinalize_percentile_rank": 1}
	if !maps.Equal(counts, want) {
		t.Errorf("dropped counts = %v, want %v", counts, want)
	}
}
