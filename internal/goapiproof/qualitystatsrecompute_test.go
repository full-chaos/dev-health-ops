package goapiproof

import (
	"math"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/units"
)

// TestEvidenceQualityBands_MatchWriterThresholds walks every band edge
// through the production band function: each band's Low and High band to
// that band, the float just below Low to the band below, the float just
// above High to the band above, and the ends of the clamp's domain are the
// outer edges. A drift between units.EvidenceQualityBandFloors,
// units.EvidenceQualityBand and this shape's intervals fails here.
func TestEvidenceQualityBands_MatchWriterThresholds(t *testing.T) {
	if len(evidenceQualityBands) != len(units.EvidenceQualityBandFloors) {
		t.Fatalf("%d intervals for %d production bands", len(evidenceQualityBands), len(units.EvidenceQualityBandFloors))
	}
	if got := units.ClampUnit(-1); got != evidenceQualityBands[0].Low {
		t.Fatalf("ClampUnit(-1) = %v, want lowest band Low %v", got, evidenceQualityBands[0].Low)
	}
	top := evidenceQualityBands[len(evidenceQualityBands)-1]
	if got := units.ClampUnit(2); got != top.High {
		t.Fatalf("ClampUnit(2) = %v, want highest band High %v", got, top.High)
	}
	for i, band := range evidenceQualityBands {
		for _, edge := range []float64{band.Low, band.High} {
			if got := units.EvidenceQualityBand(edge); got != band.Name {
				t.Fatalf("EvidenceQualityBand(%v) = %q, want %q", edge, got, band.Name)
			}
		}
		if i > 0 {
			below := math.Nextafter(band.Low, math.Inf(-1))
			if got := units.EvidenceQualityBand(below); got != evidenceQualityBands[i-1].Name {
				t.Fatalf("EvidenceQualityBand(%v) = %q, want %q", below, got, evidenceQualityBands[i-1].Name)
			}
			if prev := evidenceQualityBands[i-1]; prev.High != below {
				t.Fatalf("band %q High %v is not the float just below band %q Low %v", prev.Name, prev.High, band.Name, band.Low)
			}
		}
		if i+1 < len(evidenceQualityBands) {
			above := math.Nextafter(band.High, math.Inf(1))
			if got := units.EvidenceQualityBand(above); got != evidenceQualityBands[i+1].Name {
				t.Fatalf("EvidenceQualityBand(%v) = %q, want %q", above, got, evidenceQualityBands[i+1].Name)
			}
		}
	}
}

// TestEvidenceQualityBandsFrom_FollowsTheFloors builds intervals from a
// different set of floors: the intervals follow the floors they are given,
// so the shape reads the production thresholds rather than a copy.
func TestEvidenceQualityBandsFrom_FollowsTheFloors(t *testing.T) {
	got := evidenceQualityBandsFrom([]units.EvidenceQualityBandFloor{{Name: "a", Floor: 0}, {Name: "b", Floor: 0.5}}, 1)
	want := []evidenceQualityBand{{Name: "a", Low: 0, High: math.Nextafter(0.5, math.Inf(-1))}, {Name: "b", Low: 0.5, High: 1}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("evidenceQualityBandsFrom = %+v, want %+v", got, want)
	}
}
func f64(v float64) *float64 { return &v }

// TestRecomputeQualityDrivers_Boundaries holds each threshold at its
// boundary (not reported) and one step past it (reported), over 100 rows.
func TestRecomputeQualityDrivers_Boundaries(t *testing.T) {
	below04 := math.Nextafter(0.4, 0)
	above025 := math.Nextafter(0.25, 1)
	bands := func(unknown, lowPlus int64) map[string]int64 {
		return map[string]int64{"high": 0, "moderate": 100 - unknown - lowPlus, "low": lowPlus, "very_low": 0, "unknown": unknown}
	}
	cases := []struct {
		name         string
		bands        map[string]int64
		mean, stddev *float64
		want         []string
		determinable bool
	}{
		{"unknown share at 0.3, known floor at 0.7", bands(30, 0), f64(0.7), f64(0.1), []string{}, true},
		{"unknown share past 0.3, known floor below 0.7", bands(31, 0), f64(0.7), f64(0.1), nil, false},
		{"mean at 0.4", bands(0, 0), f64(0.4), f64(0.1), []string{}, true},
		{"mean just below 0.4", bands(0, 0), f64(below04), f64(0.1), []string{"low_text_signal"}, true},
		{"stddev at 0.25", bands(0, 0), f64(0.7), f64(0.25), []string{}, true},
		{"stddev just above 0.25", bands(0, 0), f64(0.7), f64(above025), []string{"high_uncertainty_spread"}, true},
		{"low share at 0.5", bands(0, 50), f64(0.7), f64(0.1), []string{}, true},
		{"low share past 0.5", bands(0, 51), f64(0.7), f64(0.1), []string{"weak_cross_links"}, true},
		{"null mean and stddev", bands(0, 0), nil, nil, []string{}, true},
	}
	for _, tc := range cases {
		got, ok := RecomputeQualityDrivers(100, tc.bands, tc.mean, tc.stddev)
		if ok != tc.determinable || (ok && !equalStringLists(got, tc.want)) {
			t.Fatalf("%s: drivers = %v ok = %v, want %v ok = %v", tc.name, got, ok, tc.want, tc.determinable)
		}
	}
	// total 0 falls back to the band_counts sum for T, and
	// quality_known_count <= total = 0 determines thin_component present.
	got, ok := RecomputeQualityDrivers(0, bands(0, 51), f64(0.7), f64(0.1))
	if !ok || !equalStringLists(got, []string{"weak_cross_links", "thin_component"}) {
		t.Fatalf("total 0: drivers = %v ok = %v, want [weak_cross_links thin_component] true", got, ok)
	}
}

// reportedStats computes a population's mean and stddev the way
// avgIf/stddevPopIf do in float64: one pass of sum and sum of squares,
// varPop = sumsq/n - mean^2.
func reportedStats(values []float64) (mean, stddev float64) {
	var sum, sq float64
	for _, v := range values {
		sum += v
		sq += v * v
	}
	n := float64(len(values))
	mean = sum / n
	// varPop's sum-of-squares form, (m2 - m1*m1/m0)/m0.
	return mean, math.Sqrt(math.Max((sq-sum*sum/n)/n, 0))
}

func equalStringLists(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
