package workitemmetrics

import (
	"math"
	"testing"
)

func TestPercentileDropsNonFinite(t *testing.T) {
	mixed := []float64{math.Inf(1), 8, math.NaN(), 2, math.Inf(-1)}
	allNonFinite := []float64{math.Inf(1), math.NaN(), math.Inf(-1)}
	// The median of [2, 8] is 5.
	if got := Percentile(mixed, 50); got == nil {
		t.Error("mixed input: got nil, want 5")
	} else if *got != 5 {
		t.Errorf("mixed input: got %v, want 5", *got)
	}
	if got := Percentile(allNonFinite, 50); got != nil {
		t.Errorf("all-non-finite input: got %v, want nil", *got)
	}
}
