package goapiproof

import (
	"fmt"
	"testing"
)

// This file exercises HeatmapAxisTieGroupShape (heatmapaxistiegroup.go):
// small synthetic bodies isolating each rule, and full Compare() runs
// against heatmapRepoTouchpointsAxisTieGroupDefect (restcorpus.go) for
// the four cases the class ruling names by exact finding count.

func heatmapAxisTieGroupTestShape() *HeatmapAxisTieGroupShape {
	return &HeatmapAxisTieGroupShape{
		CellsListPath: "data.cells",
		CellKeyFields: []string{"x", "y"},
		NameField:     "y",
		AxisListPath:  "data.axes.y",
	}
}

// TestHeatmapSumTotalsByName_DeterministicAcrossMapOrder pins this
// review round's own reproduction against heatmapSumTotalsByName as it
// stood before this fix (heatmapaxistiegroup.go, previously summing in
// Go's own randomized map iteration order): ten fractional values that
// are not exactly representable in float64, summed into the SAME name
// across 500 independently constructed maps (each fresh map's own
// iteration order is independently randomized by the Go runtime), must
// produce the byte-identical total every run -- float64 addition is not
// associative, and this shape's own tie-group classification depends on
// exact equality between two such totals.
func TestHeatmapSumTotalsByName_DeterministicAcrossMapOrder(t *testing.T) {
	values := []float64{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.1}

	var want float64
	for i := 0; i < 500; i++ {
		cells := map[string]heatmapCellRow{}
		for j, v := range values {
			key := fmt.Sprintf("x%02d\x1ffileA", j)
			cells[key] = heatmapCellRow{key: key, file: "fileA", value: v}
		}
		totals := heatmapSumTotalsByName(cells)
		got, ok := totals["fileA"]
		if !ok {
			t.Fatalf("run %d: fileA missing from totals %+v", i, totals)
		}
		if i == 0 {
			want = got
			continue
		}
		if got != want {
			t.Fatalf("run %d: total = %v, want %v (byte-identical across every run)", i, got, want)
		}
	}
}
