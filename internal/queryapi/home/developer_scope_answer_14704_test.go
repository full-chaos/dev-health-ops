package home

import (
	"context"
	"testing"
	"time"
)

// A developer id that exists and one that does not must be answered alike (CHAOS-14704): same empty reason and same
// number of statements, so a caller cannot tell from the answer whether the id exists.
func TestFilterEmptyReasonOfAKnownAndAnUnknownDeveloperIsTheSame(t *testing.T) {
	for name, repos := range map[string][]string{
		"no repository named":  nil,
		"a repository named":   {"api-server"},
		"an unknown repo name": {"no-such-repo"},
	} {
		type answer struct {
			reason     string
			statements int
		}
		answers := map[string]answer{}
		for kind, id := range map[string]string{"known": "dev@example.com", "unknown": "nope"} {
			c := newExistenceClient()
			f, err := ResolveScope(context.Background(), c, "org-a", Filters{Scope: ScopeFilter{Level: "developer", IDs: []string{id}}, What: WhatFilter{Repos: repos}})
			if err != nil {
				t.Fatalf("%s %s: %v", name, kind, err)
			}
			if got := f.Scope.Unresolved(); got != (kind == "unknown") {
				t.Fatalf("%s %s: Unresolved() = %v", name, kind, got)
			}
			before := len(c.statements)
			reason, err := filterEmptyReason(context.Background(), c, f, "org-a", time.Now())
			if err != nil {
				t.Fatalf("%s %s: %v", name, kind, err)
			}
			a := answer{statements: len(c.statements) - before}
			if reason != nil {
				a.reason = string(*reason)
			}
			answers[kind] = a
		}
		if answers["known"] != answers["unknown"] {
			t.Errorf("%s: known developer answers %+v, unknown developer answers %+v, want the same", name, answers["known"], answers["unknown"])
		}
	}
}
