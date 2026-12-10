package icfinalize

import (
	"math"
	"testing"
)

func TestPercentileRankDropsNonFinite(t *testing.T) {
	mixed := []float64{math.Inf(1), 8, math.NaN(), 2, math.Inf(-1)}
	allNonFinite := []float64{math.Inf(1), math.NaN(), math.Inf(-1)}
	// One of [2, 8] falls below the probe 4.
	if got := PercentileRank(mixed, 4); got != 0.5 {
		t.Errorf("mixed input: got %v, want 0.5", got)
	}
	if got := PercentileRank(allNonFinite, 4); got != 0.5 {
		t.Errorf("all-non-finite input: got %v, want 0.5", got)
	}
	for _, probe := range allNonFinite {
		if got := PercentileRank([]float64{2, 8}, probe); got != 0.5 {
			t.Errorf("non-finite probe %v: got %v, want 0.5", probe, got)
		}
	}
}
