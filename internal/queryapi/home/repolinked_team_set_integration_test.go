//go:build integration

package home

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// setItems are the items of the team-set cells, all linked to repository 1 and done in
// the current window. t-alpha and t-beta are the set.
//   - gh:set#1: primary t-gamma (outside the set), co-owner t-alpha.
//   - gh:set#2: primary t-alpha, co-owner t-beta (two teams of the set).
//   - gh:set#3: primary t-gamma only.
//   - gh:set#4: primary t-beta only.
//   - gh:set#5: an open item of t-gamma that blocks gh:set#1 and gh:set#3 from 08-16.
//
// coOwners false leaves out the co-owner rows.
func setItems(coOwners bool) []viewWorldItem {
	links := func(pr int) []viewWorldLink { return []viewWorldLink{{oracleR1, "native", pr}} }
	attrs := func(primary, co string) []viewWorldAttr {
		out := at(oracleR1, primary)
		if coOwners && co != "" {
			out = append(out, viewWorldAttr{repo: oracleR1, team: co, computed: viewWorldT, coOwner: true})
		}
		return out
	}
	items := []viewWorldItem{
		{id: "gh:set#1", provider: "github", typ: "task", status: "done", projectID: "a/r", created: "2026-08-12 09:00:00", started: "2026-08-13 09:00:00", done: "2026-08-20 09:00:00", assignee: "ann",
			stored: st(oracleR1), attrs: attrs("t-gamma", "t-alpha"), links: links(2001)},
		{id: "gh:set#2", provider: "github", typ: "task", status: "done", projectID: "a/r", created: "2026-08-12 09:00:00", started: "2026-08-14 09:00:00", done: "2026-08-21 09:00:00", assignee: "bob",
			stored: st(oracleR1), attrs: attrs("t-alpha", "t-beta"), links: links(2002)},
		{id: "gh:set#3", provider: "github", typ: "task", status: "done", projectID: "a/r", created: "2026-08-12 09:00:00", started: "2026-08-14 09:00:00", done: "2026-08-22 09:00:00", assignee: "cy",
			stored: st(oracleR1), attrs: at(oracleR1, "t-gamma"), links: links(2003)},
		{id: "gh:set#4", provider: "github", typ: "task", status: "done", projectID: "a/r", created: "2026-08-12 09:00:00", started: "2026-08-15 09:00:00", done: "2026-08-23 09:00:00", assignee: "dee",
			stored: st(oracleR1), attrs: at(oracleR1, "t-beta"), links: links(2004)},
		{id: "gh:set#5", provider: "github", typ: "task", status: "in_progress", projectID: "a/r", created: "2026-08-05 09:00:00", started: "2026-08-06 09:00:00", assignee: "eve",
			stored: st(oracleR1), attrs: at(oracleR1, "t-gamma"), links: links(2005)},
	}
	for _, i := range []int{0, 2} {
		items[i].blockers = []viewWorldBlocker{{id: "gh:set#5", from: "2026-08-16 12:00:00"}}
	}
	return items
}

// The request-time read of a team set with a repository filter counts an item once
// when any team of the set owns a live copy of it, whatever its primary team: for
// {t-alpha, t-beta}, gh:set#1 (co-owner t-alpha, primary outside the set), gh:set#2
// (two teams of the set, once) and gh:set#4, not gh:set#3. One team and the
// organization are unchanged; the owner rows of another organization never count.
func TestRepoLinkedTeamSetCountsACoOwnedItemOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	admin, client := newHomeTestClickHouse(ctx, t)
	start, end := time.Date(2026, 8, 18, 0, 0, 0, 0, time.UTC), time.Date(2026, 8, 25, 0, 0, 0, 0, time.UTC)
	cmpStart := time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC)

	orgs := map[bool]string{}
	for _, coOwners := range []bool{true, false} {
		org := fmt.Sprintf("teamset-%v", coOwners)
		items := setItems(coOwners)
		viewWorldSeed(ctx, t, admin, org, items, func(viewWorldItem) bool { return true })
		viewWorldFill(ctx, t, admin, org)
		orgs[coOwners] = org
	}
	read := func(t *testing.T, org, name string, scope ScopeFilter) MetricDelta {
		t.Helper()
		got, err := computeMetricDelta(ctx, client, metricSpecByName(t, name), start, end, cmpStart, start, Filters{What: WhatFilter{Repos: []string{oracleR1}}, Scope: scope}, org, end)
		if err != nil {
			t.Fatalf("%s %+v: %v", name, scope, err)
		}
		return got
	}
	team := func(ids ...string) ScopeFilter { return ScopeFilter{Level: "team", IDs: ids} }
	cases := []struct {
		name       string
		coOwners   bool
		scope      ScopeFilter
		throughput float64
	}{
		{"set counts a co-owned item whose primary team is outside the set", true, team("t-alpha", "t-beta"), 3},
		{"set with the outside primary team counts each item once", true, team("t-beta", "t-gamma"), 4},
		{"one team is unchanged", true, team("t-alpha"), 2},
		{"the organization is unchanged", true, ScopeFilter{}, 4},
		{"the owner rows of another organization never count", false, team("t-alpha", "t-beta"), 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := read(t, orgs[c.coOwners], "throughput", c.scope)
			if !got.HasData || got.Value != c.throughput {
				t.Errorf("set %+v throughput = %v (data %v), want %v", c.scope.IDs, got.Value, got.HasData, c.throughput)
			}
		})
	}
	// blocked_work: the blocked hours of gh:set#1 (stored under t-gamma) count for the set once, so the set reads what t-alpha reads alone.
	t.Run("set blocked hours of a co-owned item count once", func(t *testing.T) {
		set := read(t, orgs[true], "blocked_work", team("t-alpha", "t-beta"))
		one := read(t, orgs[true], "blocked_work", team("t-alpha"))
		if !set.HasData || !one.HasData || set.Value != one.Value {
			t.Errorf("blocked_work set = %v (data %v), t-alpha alone = %v (data %v): want equal and with data", set.Value, set.HasData, one.Value, one.HasData)
		}
	})
}
