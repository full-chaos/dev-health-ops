// Package percentileinput normalizes input series for float percentile and median kernels.
package percentileinput

import (
	"context"
	"math"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// Kernel identifies a caller of DropNonFinite and bounds its metric label.
type Kernel uint8

const (
	BenchmarkingPercentile Kernel = iota
	BenchmarkingRank
	CICDPercentile
	RepoUserPercentile
	RepoUserPercentileOrNil
	RepoUserExportedPercentile
	RepoUserMedian
	IncidentPercentile
	TestopsRiskMedian
	TestopsPercentile
	TestopsMedian
	DeployPercentile
	NumericalMedian
	WorkItemPercentile
	ICFinalizeRank
	ThroughputForecastPercentile
	kernelCount
)

var kernelNames = [kernelCount]string{
	BenchmarkingPercentile:       "benchmarking_percentile",
	BenchmarkingRank:             "benchmarking_percentile_rank",
	CICDPercentile:               "cicd_percentile",
	RepoUserPercentile:           "repouser_percentile",
	RepoUserPercentileOrNil:      "repouser_percentile_or_nil",
	RepoUserExportedPercentile:   "repouser_exported_percentile",
	RepoUserMedian:               "repouser_median",
	IncidentPercentile:           "incident_percentile",
	TestopsRiskMedian:            "testops_risk_median",
	TestopsPercentile:            "testops_percentile",
	TestopsMedian:                "testops_median",
	DeployPercentile:             "deploy_percentile",
	NumericalMedian:              "numerical_median",
	WorkItemPercentile:           "workitemmetrics_percentile",
	ICFinalizeRank:               "icfinalize_percentile_rank",
	ThroughputForecastPercentile: "throughputforecast_percentile",
}

const droppedValuesName = "dev_health_percentile_nonfinite_values_dropped_total"

var droppedValues = func() metric.Int64Counter {
	counter, err := otel.Meter("github.com/full-chaos/dev-health-ops/internal/platform/percentileinput").Int64Counter(
		droppedValuesName,
		metric.WithDescription("Number of NaN and infinite values dropped from percentile, percentile-rank, and median input series."))
	if err != nil {
		return noop.Int64Counter{}
	}
	return counter
}()

// DropNonFinite returns the finite values in their original order without
// modifying values. The result aliases values when every element is finite.
func DropNonFinite(values []float64, kernel Kernel) []float64 {
	for i, value := range values {
		if !math.IsNaN(value) && !math.IsInf(value, 0) {
			continue
		}
		finite := make([]float64, i, len(values)-1)
		copy(finite, values[:i])
		for _, candidate := range values[i+1:] {
			if !math.IsNaN(candidate) && !math.IsInf(candidate, 0) {
				finite = append(finite, candidate)
			}
		}
		if kernel < kernelCount {
			droppedValues.Add(context.Background(), int64(len(values)-len(finite)),
				metric.WithAttributes(attribute.String("kernel", kernelNames[kernel])))
		}
		return finite
	}
	return values
}
