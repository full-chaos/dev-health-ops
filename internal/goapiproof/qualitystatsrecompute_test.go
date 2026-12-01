package goapiproof

import (
	"math"
	"math/big"
	"math/rand/v2"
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

func outsidePaths(result Result) map[string]bool {
	covered := map[string]bool{}
	for _, f := range result.Findings {
		covered[tieredPath(f.Path)] = true
	}
	return covered
}

func f64(v float64) *float64 { return &v }

var qualityDriversShapeUnderTest = &QualityDriversRecomputeShape{
	StatsPath:   "data.evidence_quality_stats",
	DriversPath: "data.evidence_quality_stats.quality_drivers",
}

var bandMomentShapeUnderTest = &BandMomentSubsetShape{
	StatsPath:  "data.evidence_quality_stats",
	MeanPath:   "data.evidence_quality_stats.mean",
	StddevPath: "data.evidence_quality_stats.stddev",
}

// momentsOf returns the population mean and standard deviation of values.
func momentsOf(values ...float64) (*float64, *float64) {
	var sum, sq float64
	for _, v := range values {
		sum += v
		sq += v * v
	}
	n := float64(len(values))
	mean := sum / n
	variance := sq/n - mean*mean
	sd := math.Sqrt(math.Max(variance, 0))
	return &mean, &sd
}

// TestMomentPairRefusal pins each bound on a four-row population, two
// very_low and two moderate. For mean 0.45 the least E[x^2] is 0.225
// (0.3, 0.3, 0.6, 0.6) and the greatest is 0.33 (0, 0.2, 0.8, 0.8).
func TestMomentPairRefusal(t *testing.T) {
	counts := map[string]int64{"very_low": 2, "low": 0, "moderate": 2, "high": 0}
	cases := []struct {
		name     string
		n        int64
		mean, e2 float64
		want     string
	}{
		{"no rows", 0, 0.45, 0.25, momentPairEmpty},
		{"mean at the low edge", 4, 0.3, 0.18, ""},
		{"mean below the low edge", 4, 0.29, 0.18, momentPairMeanBelow},
		{"mean just inside the high edge", 4, 0.59, 0.39, ""},
		{"level in a higher band than the first non-empty one", 4, 0.59, 0.38, momentPairSecondBelow},
		{"mean above the high edge", 4, 0.61, 0.4, momentPairMeanAbove},
		{"E[x^2] at the least", 4, 0.45, 0.225, ""},
		{"E[x^2] below the least", 4, 0.45, 0.224, momentPairSecondBelow},
		{"E[x^2] just below the greatest", 4, 0.45, 0.3299, ""},
		{"E[x^2] just above the greatest", 4, 0.45, 0.3301, momentPairSecondAbove},
	}
	for _, tc := range cases {
		if got := momentPairRefusal(counts, tc.n, tc.mean, tc.e2, momentError{}); got != tc.want {
			t.Fatalf("%s: refusal = %q, want %q", tc.name, got, tc.want)
		}
	}
	// An upper-edge mean for 1183 very_low + 258 high rows forces every
	// value to its High (0.4 and 1.0), so stddev 0 is impossible.
	edge := map[string]int64{"very_low": 1183, "low": 0, "moderate": 0, "high": 258}
	edgeMean := 0.5074253990284525
	if got := momentPairRefusal(edge, 1441, edgeMean, edgeMean*edgeMean, reportedMomentError(1441)); got != momentPairSecondBelow {
		t.Fatalf("upper-edge mean with stddev 0: refusal = %q, want %q", got, momentPairSecondBelow)
	}
	// A mean rounded just past the upper edge still puts every value at
	// its High.
	past := (1183*0.4 + 258*1.0) / 1441 * (1 + 1e-15)
	if past*1441 <= 1183*0.4+258*1.0 {
		t.Fatalf("test mean %v is not past the upper edge", past)
	}
	if got := momentPairRefusal(edge, 1441, past, past*past, reportedMomentError(1441)); got != momentPairSecondBelow {
		t.Fatalf("mean just past the upper edge with stddev 0: refusal = %q, want %q", got, momentPairSecondBelow)
	}
	// A sum exactly on the lower edge of 28 low + 2 high rows (every value
	// at its Low), with an empty band below the first non-empty one:
	// E[x^2] is exactly (28*0.16 + 2*0.64)/30 = 0.192, so anything below
	// it is refused as below the least.
	lowEdge := map[string]int64{"very_low": 0, "low": 28, "moderate": 0, "high": 2}
	if got := momentSumPairRefusal(lowEdge, 30, new(big.Rat).SetFloat64(momentBreaks(lowEdge)[0]), 0.192-0.0001, reportedMomentError(30)); got != momentPairSecondBelow {
		t.Fatalf("lower-edge sum over an empty lower band: refusal = %q, want %q", got, momentPairSecondBelow)
	}
	// One row has variance 0 whatever its value.
	one := map[string]int64{"very_low": 1, "low": 0, "moderate": 0, "high": 0}
	if got := momentPairRefusal(one, 1, 0.2, 0.2*0.2+0.02, reportedMomentError(1)); got != momentPairSecondAbove {
		t.Fatalf("one row with stddev sqrt(0.02): refusal = %q, want %q", got, momentPairSecondAbove)
	}
	// Values exactly on one band edge, with no reported rounding: this
	// function's own arithmetic must not refuse them.
	top := map[string]int64{"very_low": 0, "low": 0, "moderate": 0, "high": 1516}
	if got := momentPairRefusal(top, 1516, 0.8, 0.8*0.8, momentError{}); got != "" {
		t.Fatalf("1516 values all 0.8, exact stats: refusal = %q, want none", got)
	}
}

// TestMomentGreatestSquares_MatchesEveryVertex compares
// momentGreatestSquares with the greatest sum of squares over every
// vertex (each value at its band's Low or High, at most one free) on
// random small populations, so a vertex the threshold enumeration misses
// fails here.
func TestMomentGreatestSquares_MatchesEveryVertex(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	checked := 0
	for trial := 0; trial < 20000; trial++ {
		var rows []evidenceQualityBand
		counts := map[string]int64{}
		size := 1 + rng.IntN(8)
		for i := 0; i < size; i++ {
			band := evidenceQualityBands[rng.IntN(len(evidenceQualityBands))]
			rows = append(rows, band)
			counts[band.Name]++
		}
		var lo, hi float64
		for _, r := range rows {
			lo += r.Low
			hi += r.High
		}
		// Half the sums sit within one band width of either end, where
		// the free value alone carries the surplus.
		var sum float64
		switch trial % 4 {
		case 0:
			sum = lo + rng.Float64()*math.Min(0.4, hi-lo)
		case 1:
			sum = hi - rng.Float64()*math.Min(0.4, hi-lo)
		default:
			sum = lo + rng.Float64()*(hi-lo)
		}
		want := math.Inf(-1)
		for free := 0; free < len(rows); free++ {
			for mask := 0; mask < 1<<len(rows); mask++ {
				var s, sq float64
				for i, r := range rows {
					if i == free {
						continue
					}
					v := r.Low
					if mask&(1<<i) != 0 {
						v = r.High
					}
					s += v
					sq += v * v
				}
				x := sum - s
				if x < rows[free].Low-1e-12 || x > rows[free].High+1e-12 {
					continue
				}
				want = math.Max(want, sq+x*x)
			}
		}
		got := momentGreatestSquares(counts, sum, 0)
		if math.Abs(got-want) > 1e-9 {
			t.Fatalf("counts %v sum %v: momentGreatestSquares = %v, every-vertex greatest = %v", counts, sum, got, want)
		}
		checked++
	}
	if checked == 0 {
		t.Fatalf("no population checked")
	}
	// Every value at its band's High: the threshold band's own count caps
	// k, and that capped vertex is the only one.
	allHigh := map[string]int64{"very_low": 4}
	if got := momentGreatestSquares(allHigh, 1.6, 0); math.Abs(got-0.64) > 1e-12 {
		t.Fatalf("four very_low values at 0.4: momentGreatestSquares = %v, want 0.64", got)
	}
	// 1531 low and 2 moderate rows with mean 0.6: the greatest puts both
	// moderate rows at 0.8 and two low rows at 0.4 (1529*0.36 + 2*0.16 +
	// 2*0.64 = 552.04). Rounding in the k range can put the high endpoint
	// one step short there, and the low endpoint then carries the vertex.
	atBreak := map[string]int64{"low": 1531, "moderate": 2}
	if got := momentGreatestSquares(atBreak, 919.8, 0); math.Abs(got-552.04) > 1e-9 {
		t.Fatalf("1531 low + 2 moderate at mean 0.6: momentGreatestSquares = %v, want 552.04", got)
	}
}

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

// bandCountsOf returns the [high, moderate, low, very_low, unknown] band
// counts of values banded by the writer's own thresholds.
func bandCountsOf(values []float64) [5]int {
	var counts [5]int
	for _, v := range values {
		switch units.EvidenceQualityBand(v) {
		case "high":
			counts[0]++
		case "moderate":
			counts[1]++
		case "low":
			counts[2]++
		default:
			counts[3]++
		}
	}
	return counts
}
