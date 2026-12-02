package workitemmetrics

import (
	"testing"
	"time"
)

func TestFlowBreakdownTieOneSidedChainsAreOrderFree(t *testing.T) {
	start := time.Date(2026, 8, 3, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	tr := func(hours int, from, to string) Transition {
		return Transition{WorkItemID: "item-1", OccurredAt: start.Add(time.Duration(hours) * time.Hour), FromStatus: from, ToStatus: to}
	}
	cases := []struct {
		name       string
		fixed      []Transition
		tie        []Transition
		wantActive float64
		wantWait   float64
	}{
		{
			name:       "mixed active and wait chain splits both sides",
			fixed:      []Transition{tr(0, "", "in_progress")},
			tie:        []Transition{tr(6, "in_progress", "in_review"), tr(6, "in_review", "blocked")},
			wantActive: 6, wantWait: 18,
		},
		{
			name:       "all-active chain has no wait",
			fixed:      []Transition{tr(0, "", "in_progress")},
			tie:        []Transition{tr(6, "in_progress", "in_review"), tr(6, "in_review", "in_progress")},
			wantActive: 24, wantWait: 0,
		},
		{
			name:       "all-wait chain has no active",
			fixed:      []Transition{tr(0, "", "blocked")},
			tie:        []Transition{tr(6, "blocked", "waiting"), tr(6, "waiting", "review_requested")},
			wantActive: 0, wantWait: 24,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			orders := permuteTransitions(tc.tie)
			if len(orders) != 2 {
				t.Fatalf("want both row orders, got %d", len(orders))
			}
			for _, order := range orders {
				transitions := append(append([]Transition(nil), tc.fixed...), order...)
				active, wait := FlowBreakdown(start, end, transitions)
				if active != tc.wantActive || wait != tc.wantWait {
					t.Errorf("tie order %s: got active=%v wait=%v, want active=%v wait=%v",
						toStatuses(order), active, wait, tc.wantActive, tc.wantWait)
				}
			}
		})
	}
}
