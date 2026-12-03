//go:build integration

package home

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// fanOutItems are the items of the team fan-out cells. Every item is linked to
// repository 1 and done in the current window. t-alpha holds repository 1, t-gamma
// both repositories (viewWorldHolds).
//   - gh:fan#1: two live copies, the current one (repository 1) of t-alpha, the
//     older one (repository 2) of t-gamma.
//   - gh:fan#2: one copy of t-alpha with co-owner t-gamma.
//   - gh:fan#3: the current copy of t-alpha; an older copy of t-gamma done before
//     both windows, so it is live on no day and adds no team.
//   - gh:fan#4: one copy of t-gamma only.
//   - gh:fan#5: an open item of t-alpha that blocks gh:fan#1 to gh:fan#4 from 08-16, so
//     each of them has blocked hours in both windows.
//
// coOwners false leaves out every team but the primary team of the current copy.
func fanOutItems(coOwners bool) []viewWorldItem {
	older := "2026-08-25 23:00:00"
	links := func(pr int) []viewWorldLink { return []viewWorldLink{{oracleR1, "native", pr}} }
	items := []viewWorldItem{
		{id: "gh:fan#1", provider: "github", typ: "task", status: "done", projectID: "a/r", created: "2026-08-12 09:00:00", started: "2026-08-13 09:00:00", done: "2026-08-20 09:00:00", assignee: "ann",
			stored: []viewWorldStored{{repo: oracleR1, synced: viewWorldT}, {repo: oracleR2, synced: older}},
			attrs:  []viewWorldAttr{{repo: oracleR1, team: "t-alpha", computed: viewWorldT}, {repo: oracleR2, team: "t-gamma", computed: viewWorldT}}, links: links(1001)},
		{id: "gh:fan#2", provider: "github", typ: "task", status: "done", projectID: "a/r", created: "2026-08-12 09:00:00", started: "2026-08-14 09:00:00", done: "2026-08-21 09:00:00", assignee: "bob",
			stored: st(oracleR1),
			attrs:  []viewWorldAttr{{repo: oracleR1, team: "t-alpha", computed: viewWorldT}, {repo: oracleR1, team: "t-gamma", computed: viewWorldT, coOwner: true}}, links: links(1002)},
		{id: "gh:fan#3", provider: "github", typ: "task", status: "done", projectID: "a/r", created: "2026-07-20 09:00:00", started: "2026-07-21 09:00:00", done: "2026-08-21 12:00:00", assignee: "cy",
			stored: []viewWorldStored{{repo: oracleR1, synced: viewWorldT}, {repo: oracleR2, synced: older, done: "2026-08-01 09:00:00"}},
			attrs:  []viewWorldAttr{{repo: oracleR1, team: "t-alpha", computed: viewWorldT}, {repo: oracleR2, team: "t-gamma", computed: viewWorldT}}, links: links(1003)},
		{id: "gh:fan#4", provider: "github", typ: "task", status: "done", projectID: "a/r", created: "2026-08-12 09:00:00", started: "2026-08-15 09:00:00", done: "2026-08-22 09:00:00", assignee: "dee",
			stored: st(oracleR1), attrs: at(oracleR1, "t-gamma"), links: links(1004)},
		{id: "gh:fan#5", provider: "github", typ: "task", status: "in_progress", projectID: "a/r", created: "2026-08-05 09:00:00", started: "2026-08-06 09:00:00", assignee: "eve",
			stored: st(oracleR1), attrs: at(oracleR1, "t-alpha"), links: links(1005)},
	}
	for i := range items[:4] {
		items[i].blockers = []viewWorldBlocker{{id: "gh:fan#5", from: "2026-08-16 12:00:00"}}
	}
	if !coOwners {
		for i := range items[:3] {
			items[i].attrs = []viewWorldAttr{{repo: oracleR1, team: "t-alpha", computed: viewWorldT}}
		}
	}
	return items
}

// The request-time read of one team with a repository filter counts an item for
// every team that owns a live copy of it, as the team rows of
// work_item_metrics_daily and work_item_state_durations_daily (blocked_work) do: for t-gamma, gh:fan#1 (a live copy of t-gamma),
// gh:fan#2 (co-owner) and gh:fan#4, not gh:fan#3 (its copy of t-gamma is live on no
// day). The organization counts each item once, as its org rows do (a team set:
// TestRepoLinkedTeamSetCountsACoOwnedItemOnce); one team never counts an item it owns no live copy of; the owner rows of
// another organization never count.
func TestRepoLinkedOneTeamCountsAnItemForEveryLiveCopyTeam(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	start, end := time.Date(2026, 8, 18, 0, 0, 0, 0, time.UTC), time.Date(2026, 8, 25, 0, 0, 0, 0, time.UTC)
	cmpStart := time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC)

	worlds := map[bool][2]string{}
	for _, coOwners := range []bool{true, false} {
		full, linked := fmt.Sprintf("fanout-full-%v", coOwners), fmt.Sprintf("fanout-r1-%v", coOwners)
		items := fanOutItems(coOwners)
		viewWorldSeed(ctx, t, admin, full, items, func(viewWorldItem) bool { return true })
		viewWorldSeed(ctx, t, admin, linked, items, func(item viewWorldItem) bool { return viewWorldLinkedTo(item, oracleR1) })
		// The full world's per-item blocked rows (work_item_blocked_durations_daily) are what blocked_work reads at request time.
		viewWorldFill(ctx, t, admin, full)
		viewWorldFill(ctx, t, admin, linked)
		worlds[coOwners] = [2]string{full, linked}
	}
	// compare reads one metric for scope with repository 1 named, at request time
	// in full and from the daily tables of linked, and returns both values. The two
	// are compared unless pinned is set.
	compare := func(t *testing.T, name string, scope ScopeFilter, full, linked string, pinned bool) (MetricDelta, MetricDelta) {
		t.Helper()
		spec := metricSpecByName(t, name)
		got, err := computeMetricDelta(ctx, client, spec, start, end, cmpStart, start, Filters{What: WhatFilter{Repos: []string{oracleR1}}, Scope: scope}, full, end)
		if err != nil {
			t.Fatalf("%s %+v: %v", name, scope, err)
		}
		want, err := computeMetricDelta(ctx, client, spec, start, end, cmpStart, start, Filters{Scope: scope}, linked, end)
		if err != nil {
			t.Fatalf("%s %+v (daily tables): %v", name, scope, err)
		}
		if !pinned {
			viewWorldCompare(t, fmt.Sprintf("%s scope=%+v %s", full, scope, name), got, want)
		}
		return got, want
	}
	team := func(ids ...string) ScopeFilter { return ScopeFilter{Level: "team", IDs: ids} }
	cases := []struct {
		name       string
		coOwners   bool
		scope      ScopeFilter
		throughput float64
		// pinned: metric -> {request-time value, daily-table value}; not compared across paths.
		pinned map[string][2]float64
	}{
		{"one team counts every live-copy team", true, team("t-gamma"), 3, nil},
		{"one team never counts an item it owns no live copy of", true, team("t-alpha"), 3, nil},
		// Seed: fanOutItems gh:fan#1..#5. Non-additive pair pinned per path, not compared: the repo-filtered read uses the org row form, the unfiltered read the team-set row form; both approximate (ADD-1).
		{"a team set counts each item once, non-additive pair pinned per path", true, team("t-alpha", "t-gamma"), 4,
			map[string][2]float64{"cycle_time": {11.020833333333334, 13.03125}, "wip_saturation": {154.16666666666669, 118.75}}},
		{"the organization counts each item once", true, ScopeFilter{}, 4, nil},
		{"the owner rows of another organization never count", false, team("t-gamma"), 1, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			full, linked := worlds[c.coOwners][0], worlds[c.coOwners][1]
			for _, name := range []string{"cycle_time", "throughput", "wip_saturation", "blocked_work"} {
				pin, pinned := c.pinned[name]
				got, want := compare(t, name, c.scope, full, linked, pinned)
				if pinned {
					if !got.HasData || got.Value != pin[0] {
						t.Errorf("%s request-time %+v = %v (data %v), want %v", name, c.scope, got.Value, got.HasData, pin[0])
					}
					if !want.HasData || want.Value != pin[1] {
						t.Errorf("%s daily-table %+v = %v (data %v), want %v", name, c.scope, want.Value, want.HasData, pin[1])
					}
				}
				if name == "throughput" && (!got.HasData || got.Value != c.throughput) {
					t.Errorf("throughput %+v = %v (data %v), want %v", c.scope, got.Value, got.HasData, c.throughput)
				}
				if name == "blocked_work" && !got.HasData {
					t.Errorf("blocked_work %+v has no data: every scope here holds a blocked item", c.scope)
				}
			}
		})
	}
}
