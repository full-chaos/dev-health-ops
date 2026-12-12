package providersync

import (
	"testing"
	"time"
)

// TestJiraRelationshipCanonicalizesRelatesTo is the red->green proof for
// CHAOS-5316. CF's corpus lane found 7 rows quarantined: Jira issue links
// whose Jira-reported link-type text is "relates to" (the REAL raw value
// observed in production, last_synced 2026-08-31 15:06-15:07Z) were
// normalized to relationship_type "relates" -- one underscore short of the
// canonical "relates_to" every OTHER provider (GitHub, GitLab, Linear) emits
// for the same semantic relationship (see github_work_items_rows.go:938,
// gitlab_work_items_rows.go:715/742/764). Codex round chaos-5316-2322-r1
// verified this is NOT a silent-drop bug: both internal/jobs/workgraph/edges'
// dependencyTypeMap (canonical.go:50, with an unrecognised-type fallback to
// EdgeTypeRelates at :107) and internal/queryapi/workgraph.go's
// dependencyRelationshipTypeMap (:139-146, which has explicit entries for
// BOTH "relates" and "relates_to") already handle Jira's pre-fix "relates"
// value without dropping it. The fix's real value is CONSISTENCY: Jira's raw
// value now canonicalizes to the same "relates_to" string every other
// provider writes, instead of a provider-specific "relates" spelling that
// happened to still resolve correctly downstream. Before this fix,
// jiraRelationship("relates to") returned "relates" -- this test would have
// failed to assert the canonical value against that tree.
func TestJiraRelationshipCanonicalizesRelatesTo(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		// The exact raw string CF found in production.
		{name: "exact production raw value", raw: "relates to", want: "relates_to"},
		{name: "case-insensitive", raw: "Relates To", want: "relates_to"},
		{name: "outward phrasing variant", raw: "is related to", want: "relates_to"},
		// Un-related link types must not regress.
		{name: "blocks", raw: "blocks", want: "blocks"},
		{name: "is blocked by", raw: "is blocked by", want: "blocked_by"},
		{name: "duplicates", raw: "duplicates", want: "duplicates"},
		{name: "unrecognised", raw: "clones", want: "other"},
		{name: "is caused by", raw: "is caused by", want: "caused_by"},
		{name: "causes title case", raw: "Causes", want: "caused_by"},
		{name: "causes padded", raw: " causes ", want: "caused_by"},
		{name: "was caused by stays other", raw: "was caused by", want: "other"},
		{name: "root cause of stays other", raw: "root cause of", want: "other"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := jiraRelationship(testCase.raw)
			if got != testCase.want {
				t.Fatalf("jiraRelationship(%q) = %q, want %q", testCase.raw, got, testCase.want)
			}
		})
	}
}

// TestNormalizeJiraDependenciesRelatesTo exercises the full issuelinks ->
// dependency-row path (not just the pure jiraRelationship mapper) with the
// exact production shape: a Jira issue link whose type carries "relates to"
// as both the outward and inward phrasing (Jira's own convention for its
// symmetric "Relates" link type -- both directions read the same). Covers
// BOTH the outwardIssue and inwardIssue branches of normalizeJiraDependencies
// (jira_work_items_rows.go:459/469) in one issuelinks entry each, since
// production processes them independently and a fix proven only against
// outwardIssue leaves the inward branch unverified.
func TestNormalizeJiraDependenciesRelatesTo(t *testing.T) {
	claim := Claim{Unit: Unit{OrgID: "org-1"}}
	normalizedAt, err := time.Parse(time.RFC3339, "2026-08-31T15:06:00Z")
	if err != nil {
		t.Fatal(err)
	}
	issue := map[string]any{
		"fields": map[string]any{
			"issuelinks": []any{
				map[string]any{
					"type":         map[string]any{"outward": "relates to", "inward": "relates to"},
					"outwardIssue": map[string]any{"key": "OPS-200"},
				},
				map[string]any{
					"type":        map[string]any{"outward": "relates to", "inward": "relates to"},
					"inwardIssue": map[string]any{"key": "OPS-300"},
				},
			},
		},
	}

	rows := normalizeJiraDependencies(claim, "jira:OPS-100", issue, normalizedAt)
	if len(rows) != 2 {
		t.Fatalf("got %d dependency rows, want 2: %+v", len(rows), rows)
	}

	outward := rows[0]
	if outward.RelationshipType != "relates_to" {
		t.Fatalf("outward RelationshipType = %q, want %q (raw=%q)", outward.RelationshipType, "relates_to", outward.RelationshipTypeRaw)
	}
	if outward.RelationshipTypeRaw != "relates to" {
		t.Fatalf("outward RelationshipTypeRaw = %q, want %q", outward.RelationshipTypeRaw, "relates to")
	}
	if outward.SourceWorkItemID != "jira:OPS-100" || outward.TargetWorkItemID != "jira:OPS-200" {
		t.Fatalf("unexpected outward edge direction: %+v", outward)
	}

	inward := rows[1]
	if inward.RelationshipType != "relates_to" {
		t.Fatalf("inward RelationshipType = %q, want %q (raw=%q)", inward.RelationshipType, "relates_to", inward.RelationshipTypeRaw)
	}
	if inward.RelationshipTypeRaw != "relates to" {
		t.Fatalf("inward RelationshipTypeRaw = %q, want %q", inward.RelationshipTypeRaw, "relates to")
	}
	// jiraRelationship("relates to") is symmetric (not "blocked_by"/"blocks"),
	// so the inward branch does NOT swap source/target: source is the linking
	// issue (OPS-300), target is the issue under sync (OPS-100) --
	// jira_work_items_rows.go:469-471.
	if inward.SourceWorkItemID != "jira:OPS-300" || inward.TargetWorkItemID != "jira:OPS-100" {
		t.Fatalf("unexpected inward edge direction: %+v", inward)
	}
}

// Both sides of one Jira link ("OPS-100 is caused by OPS-200" read from OPS-100,
// "OPS-200 causes OPS-100" read from OPS-200) store one caused_by key: source is the
// effect, target is the cause.
func TestNormalizeJiraDependenciesCausedBy(t *testing.T) {
	claim := Claim{Unit: Unit{OrgID: "org-1"}}
	normalizedAt := time.Date(2026, 8, 31, 15, 6, 0, 0, time.UTC)
	linkType := map[string]any{"outward": "causes", "inward": "is caused by"}

	fromEffect := normalizeJiraDependencies(claim, "jira:ACME-1", map[string]any{
		"fields": map[string]any{"issuelinks": []any{
			map[string]any{"type": linkType, "inwardIssue": map[string]any{"key": "ACME-2"}},
		}},
	}, normalizedAt)
	fromCause := normalizeJiraDependencies(claim, "jira:ACME-2", map[string]any{
		"fields": map[string]any{"issuelinks": []any{
			map[string]any{"type": linkType, "outwardIssue": map[string]any{"key": "ACME-1"}},
		}},
	}, normalizedAt)

	for name, rows := range map[string][]jiraWorkItemDependencyRow{"inward": fromEffect, "outward": fromCause} {
		if len(rows) != 1 {
			t.Fatalf("%s: got %d rows, want 1: %+v", name, len(rows), rows)
		}
		row := rows[0]
		if row.RelationshipType != "caused_by" {
			t.Fatalf("%s: RelationshipType = %q, want caused_by (raw=%q)", name, row.RelationshipType, row.RelationshipTypeRaw)
		}
		if row.SourceWorkItemID != "jira:ACME-1" || row.TargetWorkItemID != "jira:ACME-2" {
			t.Fatalf("%s: got %s -> %s, want effect jira:ACME-1 -> cause jira:ACME-2", name, row.SourceWorkItemID, row.TargetWorkItemID)
		}
	}
	if fromEffect[0].RelationshipTypeRaw != "is caused by" || fromCause[0].RelationshipTypeRaw != "causes" {
		t.Fatalf("raw names changed: %q, %q", fromEffect[0].RelationshipTypeRaw, fromCause[0].RelationshipTypeRaw)
	}
}

func TestJiraParentIDOmitsParentWithoutKey(t *testing.T) {
	for name, tc := range map[string]struct {
		value any
		want  *string
	}{
		"absent":              {nil, nil},
		"object without key":  {map[string]any{"id": "10"}, nil},
		"object empty key":    {map[string]any{"key": ""}, nil},
		"json shape with key": {map[string]any{"key": "OPS-1"}, stringPointer("jira:OPS-1")},
		"object with key":     {map[string]any{"key": "OPS-91"}, stringPointer("jira:OPS-91")},
		"object blank key":    {map[string]any{"key": "  "}, nil},
		"key with spaces":     {map[string]any{"key": " OPS-92 "}, stringPointer("jira:OPS-92")},
	} {
		t.Run(name, func(t *testing.T) {
			got := jiraRowWithParent(t, tc.value).ParentID
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("parent_id = %v, want %v", valueOrNil(got), valueOrNil(tc.want))
			}
		})
	}
}

func TestFrozenPythonParentIDAdapterMapsOnlyAKeyedJiraParent(t *testing.T) {
	for in, want := range map[string]*string{
		"jira:OPS-90": stringPointer("jira:"),
		"jira:":       stringPointer("jira:"),
		"gh:OPS-90":   stringPointer("gh:OPS-90"),
		"OPS-90":      stringPointer("OPS-90"),
		"":            stringPointer(""),
	} {
		got := frozenPythonJSONShapeParentID(&in)
		if *got != *want {
			t.Errorf("adapter(%q) = %q, want %q", in, *got, *want)
		}
	}
	if frozenPythonJSONShapeParentID(nil) != nil {
		t.Error("adapter(nil) must stay nil: a missing parent_id is a finding against a recording that holds one")
	}
}

func jiraRowWithParent(t *testing.T, parent any) jiraWorkItemRow {
	t.Helper()
	input := jiraWorkItemOraclePrepCases()[0].Input
	raw := input["raw_issue"].(map[string]any)
	fields := map[string]any{}
	for key, value := range raw["fields"].(map[string]any) {
		fields[key] = value
	}
	fields["parent"] = parent
	claim := nativeTestClaim("jira", "work-items")
	claim.OrgID = input["org_id"].(string)
	row, _, err := normalizeJiraWorkItem(
		claim,
		jiraWorkItemFixtureInput{Raw: map[string]any{"key": raw["key"], "self": raw["self"], "fields": fields}, AtlassianShape: true},
		loadRealStatusMapping(t), jiraOracleIdentity, time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	return row
}

// CHAOS-9852: the live Jira shape carries the parent as an object with a key.
func TestJiraParentKeyOnLiveShape(t *testing.T) {
	row := jiraRowWithParent(t, map[string]any{"key": "OPS-1", "fields": map[string]any{
		"issuetype": map[string]any{"name": "Story", "hierarchyLevel": 0},
	}})
	if row.ParentID == nil || *row.ParentID != "jira:OPS-1" {
		t.Fatalf("parent_id=%q want jira:OPS-1", valueOrNil(row.ParentID))
	}
}
