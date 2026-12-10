package throughputforecast

import (
	"math"
	"testing"
)

func TestPercentileDropsNonFinite(t *testing.T) {
	mixed := []float64{math.Inf(1), 8, math.NaN(), 2, math.Inf(-1)}
	allNonFinite := []float64{math.Inf(1), math.NaN(), math.Inf(-1)}
	// The median of [2, 8] is 5.
	if got := percentile(mixed, 0.5); got != 5 {
		t.Errorf("mixed input: got %v, want 5", got)
	}
	if got := percentile(allNonFinite, 0.5); got != 0 {
		t.Errorf("all-non-finite input: got %v, want 0", got)
	}
}
