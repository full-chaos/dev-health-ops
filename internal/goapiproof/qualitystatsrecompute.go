package goapiproof

import (
	"math"

	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/units"
)

// This file holds RecomputeQualityDrivers: the five quality_drivers rules
// computeQualityStats (internal/queryapi/investment) applies to one
// evidence_quality_stats body, so a test beside it can hold the two to the
// same list.

// evidenceQualityBand is one evidence-quality band and the closed value
// interval [Low, High] of every evidence_quality value stored under it.
// Both writers derive evidence_quality_band from evidence_quality with the
// same thresholds (units.EvidenceQualityBand; utils/normalization.py
// evidence_quality_band) after clamping it to [0, 1] (units.ClampUnit).
// The intervals are built from units.EvidenceQualityBandFloors -- the
// thresholds units.EvidenceQualityBand itself reads -- so the writer and
// this shape share one definition: Low is the band's floor, and High is
// the largest float64 below the next band's floor (the band excludes that
// floor), or the clamp's upper bound for the highest band.
// qualitystatsrecompute_test.go walks every edge through
// units.EvidenceQualityBand.
type evidenceQualityBand struct {
	Name      string
	Low, High float64
}

var evidenceQualityBands = evidenceQualityBandsFrom(units.EvidenceQualityBandFloors, units.ClampUnit(math.Inf(1)))

// evidenceQualityBandsFrom turns band floors, lowest first, into closed
// value intervals whose highest band ends at top.
func evidenceQualityBandsFrom(floors []units.EvidenceQualityBandFloor, top float64) []evidenceQualityBand {
	bands := make([]evidenceQualityBand, len(floors))
	for i, floor := range floors {
		high := top
		if i+1 < len(floors) {
			high = math.Nextafter(floors[i+1].Floor, math.Inf(-1))
		}
		bands[i] = evidenceQualityBand{Name: floor.Name, Low: floor.Floor, High: high}
	}
	return bands
}

// evidenceQualityUnknownBand is the band_counts key for a row with a
// NULL evidence_quality or an empty band (qualitystats.go's own
// unknown_count).
const evidenceQualityUnknownBand = "unknown"

// qualityStatsLeg is one evidence_quality_stats body's own inputs.
type qualityStatsLeg struct {
	total  int64
	bands  map[string]int64
	mean   *float64
	stddev *float64
}

// evidenceQualityBandCountKeys lists the five band_counts keys: the four
// value bands, then unknown.
func evidenceQualityBandCountKeys() []string {
	keys := make([]string, 0, len(evidenceQualityBands)+1)
	for _, band := range evidenceQualityBands {
		keys = append(keys, band.Name)
	}
	return append(keys, evidenceQualityUnknownBand)
}

// recomputeQualityDrivers applies the five rules listed at
// RecomputeQualityDrivers. ok is false when rule 5 cannot be determined
// from the body.
func recomputeQualityDrivers(leg qualityStatsLeg) ([]string, bool) {
	unknown := leg.bands[evidenceQualityUnknownBand]
	t := leg.total
	if t == 0 {
		t = bandSum(leg)
	}
	drivers := []string{}
	if t > 0 && float64(unknown)/float64(t) > 0.3 {
		drivers = append(drivers, "missing_evidence_metadata")
	}
	if leg.mean != nil && *leg.mean < 0.4 {
		drivers = append(drivers, "low_text_signal")
	}
	if leg.stddev != nil && *leg.stddev > 0.25 {
		drivers = append(drivers, "high_uncertainty_spread")
	}
	lowPlus := leg.bands["low"] + leg.bands["very_low"]
	if t > 0 && float64(lowPlus)/float64(t) > 0.5 {
		drivers = append(drivers, "weak_cross_links")
	}
	if t > 0 {
		// quality_known_count lies in [max(total - unknown, 0), total].
		// With t > 0, total is either t or 0 (t falls back to the
		// band_counts sum only when total is 0), so the ceiling total/t
		// is below 0.7 exactly when total is 0.
		knownFloor := max(leg.total-unknown, 0)
		switch {
		case leg.total == 0:
			drivers = append(drivers, "thin_component")
		case float64(knownFloor)/float64(t) < 0.7:
			return nil, false
		}
	}
	return drivers, true
}

// RecomputeQualityDrivers applies the five quality_drivers rules to one
// evidence_quality_stats body: total, band_counts keyed by the five band
// names, and mean/stddev (nil for null). ok is false when thin_component
// cannot be determined from these values. The rules, in order, with T the
// total, or the band_counts sum when total is 0:
//
//  1. missing_evidence_metadata: unknown/T > 0.3
//  2. low_text_signal: mean present and < 0.4
//  3. high_uncertainty_spread: stddev present and > 0.25
//  4. weak_cross_links: (low + very_low)/T > 0.5
//  5. thin_component: quality_known_count/T < 0.7
//
// Rule 5 reads quality_known_count, which the response does not carry. A
// NULL evidence_quality is always counted under unknown, so
// max(total - unknown, 0) <= quality_known_count <= total. When total/T <
// 0.7 rule 5 is determined present; when max(total - unknown, 0)/T >= 0.7
// it is determined absent; otherwise it cannot be determined.
func RecomputeQualityDrivers(total int64, bandCounts map[string]int64, mean, stddev *float64) (drivers []string, ok bool) {
	leg := qualityStatsLeg{total: total, bands: make(map[string]int64, len(evidenceQualityBands)+1), mean: mean, stddev: stddev}
	for _, name := range evidenceQualityBandCountKeys() {
		leg.bands[name] = bandCounts[name]
	}
	return recomputeQualityDrivers(leg)
}

func bandSum(leg qualityStatsLeg) int64 {
	var sum int64
	for _, name := range evidenceQualityBandCountKeys() {
		sum += leg.bands[name]
	}
	return sum
}
