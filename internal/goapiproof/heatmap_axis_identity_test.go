package goapiproof

import (
	"testing"
)

// This file exercises HeatmapCellBoundaryShape's own rule 6b -- the
// two-sided, tie-group-aware whole-list axis identity
// (heatmapcellboundary.go) -- through minimal synthetic fixtures plus a
// real captured GET /api/v1/heatmap hotspot_risk pair (a production
// deployed-vs-deployed prove run) and a fixture derived from it.

const (
	heatmapAxisIdentityBaselinePath           = "testdata/heatmap_hotspot_risk_pagecut_org_baseline_3747a3c5.json"
	heatmapAxisIdentityCandidatePath          = "testdata/heatmap_hotspot_risk_pagecut_org_candidate_a1926513.json"
	heatmapAxisIdentityNameOrderCandidatePath = "testdata/heatmap_hotspot_risk_pagecut_org_candidate_nameorder_e0905c95.json"
)

// heatmapAxisEntry is one file's own (baseline, candidate) cell value
// for heatmapAxisEntrantLeaverFixture.
type heatmapAxisEntry struct {
	file       string
	base, cand float64
}

func heatmapAxisShape(limit int) *HeatmapCellBoundaryShape {
	return &HeatmapCellBoundaryShape{
		CellsListPath: "data.cells", CellKeyFields: []string{"x", "y"}, FileField: "y",
		CellValuePath: "data.cells.value", AxisListPath: "data.axes.y", Limit: limit,
	}
}

// TestHeatmapAxisIdentityICandidateMatches_OvershootingGroupRefuses calls
// heatmapAxisIdentityICandidateMatches directly (bypassing
// buildHeatmapCellBoundaryPlan's own combined admission, where identity
// (ii) can independently refuse the SAME fixture and mask this function's
// own verdict): a straddling group's own accumulation overshoots limit,
// and the length check right after the loop is the ONLY thing standing
// between that overshoot and a coincidental prefix-truncation match --
// group two of the three trueGroups below has its own two names sorted
// so that truncating the overshot prefix to exactly `limit` entries
// would otherwise byte-match axisCandidate.
func TestHeatmapAxisIdentityICandidateMatches_OvershootingGroupRefuses(t *testing.T) {
	trueGroups := [][]string{
		{"a"},
		{"b", "c"},
		{"d", "z"}, // straddles limit=4 at position 3 (size 2, overshoots to 5)
	}
	axisCandidate := []string{"a", "b", "c", "d"} // matches the overshot prefix's own first 4 entries
	if heatmapAxisIdentityICandidateMatches(trueGroups, axisCandidate, 4) {
		t.Fatal("should refuse: the third group overshoots limit, and axisCandidate must not be judged against a truncated prefix")
	}
}

// TestHeatmapAxisIdentityIIBaselineMatches_OvershootingGroupRefuses is
// the same direct isolation for identity (ii)'s own length/bounds check.
func TestHeatmapAxisIdentityIIBaselineMatches_OvershootingGroupRefuses(t *testing.T) {
	baseGroups := [][]string{
		{"a"},
		{"b", "c"},
		{"d", "z"}, // straddles limit=4 the same way
	}
	axisBaseline := []string{"a", "b", "c", "d"}
	if heatmapAxisIdentityIIBaselineMatches(baseGroups, axisBaseline, 4) {
		t.Fatal("should refuse: the third group overshoots limit and len(axisBaseline)")
	}
}
