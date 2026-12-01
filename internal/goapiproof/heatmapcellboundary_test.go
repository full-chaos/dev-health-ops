package goapiproof

import (
	"encoding/json"
	"fmt"
	"sort"
	"testing"
)

// This file exercises HeatmapCellBoundaryShape (heatmapcellboundary.go)
// through two real captured GET /api/v1/heatmap hotspot_risk response
// pairs (a production deployed-vs-deployed prove run) plus small,
// self-contained synthetic bodies for the rules the real captures never
// individually isolate.

func heatmapBoundaryOptions(ticket string, limit int) Options {
	return Options{
		OrderInsensitiveLists: []OrderInsensitiveList{
			{Path: "data.cells", KeyFields: []string{"x", "y"}, Reason: "test fixture", Ticket: "CHAOS-TEST-ORDER"},
		},
		BaselineDefects: []BaselineDefect{{
			Ticket: ticket, Reason: "test fixture",
			Paths:        []string{"data.cells", "data.axes.y"},
			Intermittent: true, IntermittentReason: "test fixture",
			HeatmapCellBoundaryShape: &HeatmapCellBoundaryShape{
				CellsListPath: "data.cells",
				CellKeyFields: []string{"x", "y"},
				FileField:     "y",
				CellValuePath: "data.cells.value",
				AxisListPath:  "data.axes.y",
				Limit:         limit,
			},
		}},
	}
}

func heatmapBoundaryCell(x, y string, value float64) string {
	return fmt.Sprintf(`{"x":%q,"y":%q,"value":%s}`, x, y, jsonFloat(value))
}

func heatmapBoundaryBody(t *testing.T, cellsJSON string, axisY []string) string {
	t.Helper()
	axisJSON, err := json.Marshal(axisY)
	if err != nil {
		t.Fatalf("marshal axis: %v", err)
	}
	return fmt.Sprintf(`{"axes":{"x":[],"y":%s},"cells":[%s]}`, axisJSON, cellsJSON)
}

// heatmapBoundaryAssertOnlyAxisRippleOutside asserts the honest residue
// rule 6 leaves by design: exactly 4 data.axes.y findings stay outside,
// each pairing at least one UNTOUCHED name (never fanned out, never a
// boundary crossing, its own total identical on both legs) whose rank
// among the top-20 still shifted because a NEIGHBOURING file's total
// changed -- a real consequence of the SAME mechanism, but one rule 6
// deliberately never claims ("admitted only for names whose cell status
// this plan already admitted", never a bare axis admission). Every one
// of the 84 remaining findings (60 presence + 24 value at the cell
// level) is covered.
func heatmapBoundaryAssertOnlyAxisRippleOutside(t *testing.T, result Result) {
	t.Helper()
	if result.DifferencesOutsideBaselineDefect != 4 {
		t.Fatalf("outside = %d, want 4 (the axis-ripple residue) -- covered %v outside %v findings %+v",
			result.DifferencesOutsideBaselineDefect, result.CoveredByShape, result.OutsideByShape, result.Findings)
	}
	if result.OutsideByShape["value"] != 4 || len(result.OutsideByShape) != 1 {
		t.Fatalf("outsideByShape = %v, want exactly {value: 4}", result.OutsideByShape)
	}
}

// TestHeatmapFileSetDifference pins heatmapFileSetDifference's own
// contract directly: every file in a but not in b, nothing else, and an
// empty a returns nil with no iteration.
func TestHeatmapFileSetDifference(t *testing.T) {
	a := map[string]float64{"x": 1, "y": 2, "shared": 3}
	b := map[string]float64{"shared": 3, "z": 4}
	got := heatmapFileSetDifference(a, b)
	sort.Strings(got)
	if !equalStrings(got, []string{"x", "y"}) {
		t.Fatalf("difference = %v, want [x y]", got)
	}
	if got := heatmapFileSetDifference(map[string]float64{}, b); got != nil {
		t.Fatalf("difference over an empty map = %v, want nil", got)
	}
	if got := heatmapFileSetDifference(a, a); len(got) != 0 {
		t.Fatalf("difference of a set from itself = %v, want none", got)
	}
}

func joinJSON(items []string) string {
	out := ""
	for i, item := range items {
		if i > 0 {
			out += ","
		}
		out += item
	}
	return out
}
