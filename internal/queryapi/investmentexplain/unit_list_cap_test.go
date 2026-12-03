package investmentexplain

import (
	"slices"
	"testing"
)

// CHAOS-9257: the cap cuts on unit boundaries and says it cut.
func TestCutOnUnitBoundary(t *testing.T) {
	rows := func(ids ...string) []WorkUnitInvestmentRow {
		out := make([]WorkUnitInvestmentRow, len(ids))
		for i, id := range ids {
			out[i] = WorkUnitInvestmentRow{WorkUnitID: id}
		}
		return out
	}
	cases := []struct {
		name      string
		in        []WorkUnitInvestmentRow
		limit     int
		want      []string
		truncated bool
	}{
		{"under the cap is untouched", rows("a", "a", "b"), 4, []string{"a", "a", "b"}, false},
		{"exactly the cap is untouched", rows("a", "a", "b", "b"), 4, []string{"a", "a", "b", "b"}, false},
		{"a cut on a boundary keeps the cap", rows("a", "a", "b", "c"), 3, []string{"a", "a", "b"}, true},
		{"a cut inside a unit leaves it out whole", rows("a", "a", "b", "b", "b"), 3, []string{"a", "a"}, true},
		{"a first unit larger than the cap is kept cut", rows("a", "a", "a"), 2, []string{"a", "a"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, truncated := cutOnUnitBoundary(tc.in, tc.limit)
			var ids []string
			for _, row := range got {
				ids = append(ids, row.WorkUnitID)
			}
			if !slices.Equal(ids, tc.want) || truncated != tc.truncated {
				t.Fatalf("got %v truncated=%v, want %v truncated=%v", ids, truncated, tc.want, tc.truncated)
			}
		})
	}
}
