package reviewedges

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
)

// CHAOS-7787: bots (login ends in "[bot]") and self pairs are excluded at read time, inside the
// inner WHERE of the one statement that gives the rows and their total, before the dedup and the
// LIMIT. CHAOS-7987 adds the provider-flagged bots (reviewedges_provider_bot_test.go); CHAOS-15180
// tests both ends against one set of both roles (reviewedges_bot_set_test.go).

func TestExclusion_FragmentHasExactlyTheFiveClauses(t *testing.T) {
	f := norm(ExcludedIdentitiesFragment)
	for _, want := range []string{
		"AND NOT endsWith(lowerUTF8(trimBoth(reviewer)), '[bot]')",
		"AND NOT endsWith(lowerUTF8(trimBoth(author)), '[bot]')",
		"AND lowerUTF8(trimBoth(reviewer)) != lowerUTF8(trimBoth(author))",
	} {
		if !strings.Contains(f, want) {
			t.Errorf("fragment lacks %q: %s", want, f)
		}
	}
	if strings.Count(f, "NOT IN (") != 2 || strings.Count(f, norm(botKeySet)) != 2 || strings.Count(f, "AND ") != 17 {
		t.Errorf("fragment must hold exactly five clauses, two of them the one provider-flag set (no other heuristic): %s", f)
	}
}

func TestExclusion_SitsInTheInnerWhereBeforeFiltersGroupByAndLimit(t *testing.T) {
	for name, scope := range map[string]Scope{
		"no scope":    {},
		"repo + team": {RepoIDs: []string{"repo-a"}, TeamIDs: []string{"team-a"}},
	} {
		t.Run(name, func(t *testing.T) {
			statement, _ := scopedStatement(t, scope, 500)
			s := norm(statement)
			frag := norm(ExcludedIdentitiesFragment)
			if strings.Count(s, frag) != 1 {
				t.Fatalf("the exclusion must appear exactly once in the row statement: %s", s)
			}
			at := strings.Index(s, frag)
			until := strings.Index(s, "AND day <= {until_date:Date}")
			groupBy := strings.Index(s, "GROUP BY repo_id, reviewer, author, day")
			limit := strings.Index(s, "LIMIT {limit_n:UInt64}")
			if !(until < at && at < groupBy && groupBy < limit) {
				t.Errorf("order must be window < exclusion < GROUP BY < LIMIT: until=%d at=%d groupBy=%d limit=%d", until, at, groupBy, limit)
			}
			if r := strings.Index(s, "{repo_ids:Array(String)}"); r >= 0 && r < at {
				t.Errorf("the exclusion must come before the repo filter")
			}
			if m := strings.Index(s, teamscope.Marker); m >= 0 && m < at {
				t.Errorf("the exclusion must come before the team filter")
			}
		})
	}
}

func TestExclusion_TheTotalIsCountedOverTheKeptRows_SoTotalCountMatchesTheEdges(t *testing.T) {
	client := &fakeClient{response: &fakeRowScanner{rows: rowsFor(1)}}
	resolveWith(t, client, Scope{}, 500)
	s := norm(client.statement)
	if client.edgeReads != 1 || strings.Count(s, norm(ExcludedIdentitiesFragment)) != 1 || !strings.Contains(s, norm(totalCountColumn)) {
		t.Errorf("the total must be counted in the one statement whose rows exclude the identities (%d reads): %s", client.edgeReads, s)
	}
}

func TestExclusion_AddsNoBindingAndNoArgument(t *testing.T) {
	_, bindings := scopedStatement(t, Scope{}, 500)
	names := map[string]bool{}
	for _, b := range bindings {
		names[b.Name] = true
	}
	for _, want := range []string{"org_id", "since_date", "until_date", "limit_n"} {
		if !names[want] {
			t.Errorf("missing binding %q", want)
		}
	}
	if len(names) != 4 {
		t.Errorf("the exclusion is a constant: no binding may be added, got %v", names)
	}
}
