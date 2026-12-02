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
	// in full and from the daily tables of linked, and returns the request-time value.
	compare := func(t *testing.T, name string, scope ScopeFilter, full, linked string) MetricDelta {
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
		viewWorldCompare(t, fmt.Sprintf("%s scope=%+v %s", full, scope, name), got, want)
		return got
	}
	team := func(ids ...string) ScopeFilter { return ScopeFilter{Level: "team", IDs: ids} }
	cases := []struct {
		name       string
		coOwners   bool
		scope      ScopeFilter
		throughput float64
	}{
		{"one team counts every live-copy team", true, team("t-gamma"), 3},
		{"one team never counts an item it owns no live copy of", true, team("t-alpha"), 3},
		{"a team set counts each item once", true, team("t-alpha", "t-gamma"), 4},
		{"the organization counts each item once", true, ScopeFilter{}, 4},
		{"the owner rows of another organization never count", false, team("t-gamma"), 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			full, linked := worlds[c.coOwners][0], worlds[c.coOwners][1]
			for _, name := range []string{"cycle_time", "throughput", "wip_saturation", "blocked_work"} {
				got := compare(t, name, c.scope, full, linked)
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
