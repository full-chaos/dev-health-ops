package goapiproof

import "testing"

// This file pins the ONE repeat-segment form FloatTierB/FloatExactLeaves/
// IntegerLeaves accept for a recursive tree of unbounded depth (see
// FloatTierB's own doc comment and matchRepeatDeclaration's): a declared
// segment ending in "+" matches one or more consecutive actual segments
// equal to its own base name.

// (b) The repeat form must not match a different segment name, and must
// not match zero repetitions of its own base name.
func TestRepeatSegment_MatchRepeatingSegments_NameAndZeroRepeatBoundaries(t *testing.T) {
	cases := []struct {
		name     string
		declared []string
		actual   []string
		want     bool
	}{
		{"one repeat matches", []string{"data", "root", "children+", "value"}, []string{"data", "root", "children", "value"}, true},
		{"four repeats match", []string{"data", "root", "children+", "value"}, []string{"data", "root", "children", "children", "children", "children", "value"}, true},
		{"zero repeats does not match", []string{"data", "root", "children+", "value"}, []string{"data", "root", "value"}, false},
		{"a different segment name does not match", []string{"data", "root", "children+", "value"}, []string{"data", "root", "items", "value"}, false},
		{"a different name among repeats does not match", []string{"data", "root", "children+", "value"}, []string{"data", "root", "children", "items", "value"}, false},
		{"trailing extra segment does not match", []string{"data", "root", "children+", "value"}, []string{"data", "root", "children", "value", "extra"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := matchRepeatingSegments(tc.declared, tc.actual)
			if got != tc.want {
				t.Fatalf("matchRepeatingSegments(%v, %v) = %v, want %v", tc.declared, tc.actual, got, tc.want)
			}
		})
	}
}

// (c) The validator rejects every malformed repeat marker shape: mid-
// segment, doubled, empty base, and marking the path's own last segment.
func TestRepeatSegment_ValidatorRejectsMalformedMarkers(t *testing.T) {
	cases := []struct {
		name string
		path string
	}{
		{"mid-segment plus", "data.root.chil+dren.value"},
		{"doubled trailing plus", "data.root.children++.value"},
		{"empty base", "data.root.+.value"},
		{"marks its own last segment", "data.root.children+"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateRepeatMarker(tc.path); err == nil {
				t.Fatalf("validateRepeatMarker(%q) = nil, want an error", tc.path)
			}
		})
	}

	if err := validateRepeatMarker("data.root.children+.value"); err != nil {
		t.Fatalf("the one accepted form must validate clean, got %v", err)
	}

	// Wired through validateNumericLeaves too, over each of the three
	// tables.
	if err := validateNumericLeaves(Options{IntegerLeaves: map[string]string{"data.root.children+": "bad"}}); err == nil {
		t.Fatal("validateNumericLeaves must reject a malformed repeat marker in IntegerLeaves")
	}
	if err := validateNumericLeaves(Options{FloatTierB: map[string]string{"data.a++.value": "bad"}}); err == nil {
		t.Fatal("validateNumericLeaves must reject a malformed repeat marker in FloatTierB")
	}
}
