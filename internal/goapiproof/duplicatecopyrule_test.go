package goapiproof

import (
	"encoding/json"
	"strings"
	"testing"
)

// copyRow decodes one JSON object the way DecodeRESTSnapshot does
// (numbers as json.Number).
func copyRow(t *testing.T, raw string) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var row map[string]any
	if err := decoder.Decode(&row); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	return row
}

// TestDuplicateCopyRule_CandidateIsServedCopyInputDomain runs every cell
// of candidateIsServedCopy's input domain in one pass, under the rule the
// pull-request drilldown routes declare.
func TestDuplicateCopyRule_CandidateIsServedCopyInputDomain(t *testing.T) {
	rule := &DuplicateCopyRule{WriteOnceFields: []string{"merged_at"}, RewrittenFields: []string{"title"}}
	row := func(title, mergedAt string) string {
		return `{"id":"ABC-123","title":` + title + `,"created_at":"2024-01-01T00:00:00Z","merged_at":` + mergedAt + `}`
	}
	const merged = `"2024-01-02T00:00:00Z"`
	cases := []struct {
		name      string
		rule      *DuplicateCopyRule
		group     []string
		candidate string
		want      bool
	}{
		{"canonical: two titles, candidate equals the second", rule, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row(`"b"`, "null"), true},
		{"canonical: two titles, candidate equals the first", rule, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row(`"a"`, "null"), true},
		{"single copy equal to the candidate", rule, []string{row(`"a"`, "null")}, row(`"a"`, "null"), true},
		{"duplicate copies, all equal", rule, []string{row(`"a"`, "null"), row(`"a"`, "null")}, row(`"a"`, "null"), true},
		{"candidate title carried by no copy", rule, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row(`"c"`, "null"), false},
		{"candidate title empty string, carried by no copy", rule, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row(`""`, "null"), false},
		{"candidate title null, carried by no copy", rule, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row("null", "null"), false},
		{"copy title null, candidate equals it", rule, []string{row("null", "null"), row(`"b"`, "null")}, row("null", "null"), true},
		{"candidate title wrong scalar type", rule, []string{row(`"1"`, "null"), row(`"b"`, "null")}, row("1", "null"), false},
		{"candidate title wrong container type", rule, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row(`["a"]`, "null"), false},
		{"write-once null then populated, candidate populated with the newer title", rule, []string{row(`"a"`, "null"), row(`"b"`, merged)}, row(`"b"`, merged), true},
		{"write-once populated copy has the other title", rule, []string{row(`"a"`, "null"), row(`"b"`, merged)}, row(`"a"`, "null"), false},
		{"candidate mixes the two copies", rule, []string{row(`"a"`, "null"), row(`"b"`, merged)}, row(`"a"`, merged), false},
		{"write-once two populated values", rule, []string{row(`"a"`, merged), row(`"a"`, `"2024-01-03T00:00:00Z"`)}, row(`"a"`, merged), false},
		{"write-once same instant, naive and aware", rule, []string{row(`"a"`, "null"), row(`"b"`, `"2024-01-02T00:00:00"`)}, row(`"b"`, merged), true},
		{"write-once zero value is populated", rule, []string{row(`"a"`, "null"), row(`"b"`, "0")}, row(`"b"`, "0"), true},
		{"field outside the rule differs between copies", rule, []string{`{"id":"ABC-123","title":"a","created_at":"2024-01-01T00:00:00Z","merged_at":null}`, `{"id":"ABC-123","title":"a","created_at":"2024-01-01T00:00:01Z","merged_at":null}`}, `{"id":"ABC-123","title":"a","created_at":"2024-01-01T00:00:00Z","merged_at":null}`, false},
		{"copy carries an extra field", rule, []string{`{"id":"ABC-123","title":"a","created_at":"2024-01-01T00:00:00Z","merged_at":null,"extra":1}`, row(`"a"`, "null")}, row(`"a"`, "null"), false},
		{"copy lacks a rewritten field", rule, []string{`{"id":"ABC-123","created_at":"2024-01-01T00:00:00Z","merged_at":null}`, row(`"a"`, "null")}, row(`"a"`, "null"), false},
		{"candidate lacks a rewritten field every copy carries", rule, []string{row(`"a"`, "null"), row(`"b"`, "null")}, `{"id":"ABC-123","created_at":"2024-01-01T00:00:00Z","merged_at":null}`, false},
		{"declared fields absent from every row", rule, []string{`{"id":"ABC-123","x":1}`, `{"id":"ABC-123","x":1}`}, `{"id":"ABC-123","x":1}`, true},
		{"empty objects", rule, []string{`{}`, `{}`}, `{}`, true},
		{"empty group", rule, nil, row(`"a"`, "null"), false},
		{"nil rule, copies disagree in title", nil, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row(`"b"`, "null"), false},
		{"nil rule, copies agree", nil, []string{row(`"a"`, "null"), row(`"a"`, "null")}, row(`"a"`, "null"), true},
		{"empty rule, copies disagree in title", &DuplicateCopyRule{}, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row(`"b"`, "null"), false},
		{"rewritten only, write-once field differs", &DuplicateCopyRule{RewrittenFields: []string{"title"}}, []string{row(`"a"`, "null"), row(`"a"`, merged)}, row(`"a"`, merged), false},
		{"write-once only, title differs", &DuplicateCopyRule{WriteOnceFields: []string{"merged_at"}}, []string{row(`"a"`, "null"), row(`"b"`, "null")}, row(`"b"`, "null"), false},
		{"copies carry different rewritten keys of equal count", &DuplicateCopyRule{RewrittenFields: []string{"title", "body"}}, []string{`{"id":"ABC-123","title":"a"}`, `{"id":"ABC-123","body":"a"}`}, `{"id":"ABC-123","title":"a"}`, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			group := make([]map[string]any, len(c.group))
			for i, raw := range c.group {
				group[i] = copyRow(t, raw)
			}
			if got := c.rule.candidateIsServedCopy(group, copyRow(t, c.candidate)); got != c.want {
				t.Fatalf("candidateIsServedCopy = %v, want %v", got, c.want)
			}
		})
	}
	if rule.candidateIsServedCopy([]map[string]any{{}}, nil) {
		t.Fatal("a nil candidate must not be served, even against an empty copy")
	}
}

// TestDuplicateCopyRule_Describe pins the refusal wording per field set.
func TestDuplicateCopyRule_Describe(t *testing.T) {
	cases := []struct {
		rule *DuplicateCopyRule
		want string
	}{
		{nil, "duplicate-row"},
		{&DuplicateCopyRule{}, "duplicate-row"},
		{&DuplicateCopyRule{WriteOnceFields: []string{"a", "b"}}, "write-once a/b"},
		{&DuplicateCopyRule{RewrittenFields: []string{"c"}}, "rewritten c"},
		{&DuplicateCopyRule{WriteOnceFields: []string{"a"}, RewrittenFields: []string{"c"}}, "write-once a and rewritten c"},
	}
	for _, c := range cases {
		if got := c.rule.describe(); got != c.want {
			t.Errorf("describe(%+v) = %q, want %q", c.rule, got, c.want)
		}
	}
}

var retitleRule = &DuplicateCopyRule{RewrittenFields: []string{"title"}}

// corpusTicketMatched reports whether ticket is among result's matched
// declarations.
func corpusTicketMatched(result Result, ticket string) bool {
	for _, matched := range result.BaselineDefectsMatched {
		if matched == ticket {
			return true
		}
	}
	return false
}
