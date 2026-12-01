package goapiproof

import (
	"strings"
	"testing"
)

// The write-once merged_at guard this mode relies on is pinned upstream
// by TestGuardPullRequestMergedAtRegressionsRefusesNullOverPopulated
// (internal/providersync): a null merged_at arriving for a key whose
// stored value is populated is replaced by the stored value before the
// insert. These tests pin the comparator side only.

// writeOnceRow renders one synthetic drilldown/prs item. mergedAt is raw
// JSON ("null" or a quoted timestamp).
func writeOnceRow(number, title, mergedAt string) string {
	return `{"repo_id":"ABC-123","number":` + number + `,"title":"` + title + `","created_at":"2024-01-01T00:00:00Z","merged_at":` + mergedAt + `}`
}

func writeOnceBody(rows ...string) string {
	return `{"items":[` + strings.Join(rows, ",") + `]}`
}

const (
	writeOnceMerged      = `"2024-01-02T00:00:00Z"`
	writeOnceMergedNaive = `"2024-01-02T00:00:00"`
	writeOnceMergedOther = `"2024-01-03T00:00:00Z"`
)

// writeOnceOptions mirrors drilldownPRsParity's two dedup entries: a
// plain duplicate-row entry and a write-once entry over the given
// fields, without the datetime entry, so a difference on one of those
// fields is judged by the dedup entries alone.
func writeOnceOptions(fields ...string) Options {
	return Options{BaselineDefects: []BaselineDefect{
		{
			Ticket: "ABC-123", Reason: "test fixture",
			Paths: []string{"data.items"}, Intermittent: true, IntermittentReason: "test fixture",
			WorkGraphEdgeDedupShape: &WorkGraphEdgeDedupShape{EdgesListPath: "data.items", IDField: RESTDedupKeyField},
		},
		{
			Ticket: "ABC-456", Reason: "test fixture",
			Paths: []string{"data.items"}, Intermittent: true, IntermittentReason: "test fixture",
			WorkGraphEdgeDedupShape: &WorkGraphEdgeDedupShape{EdgesListPath: "data.items", IDField: RESTDedupKeyField, WriteOnceFields: fields},
		},
	}}
}

// TestWriteOnceRepresentative_PerFieldAgreementWithinTheSet pins the
// group rule directly, one field at a time: within the declared set, a
// field is fine whether every copy already agrees (including every copy
// null -- the still-open, still-unreviewed case) or some copies are null
// and the rest carry one identical value (by jsonValuesEqual, so a
// naive-vs-aware pair still counts as one value); two different non-null
// values for the same field refuses the whole group.
func TestWriteOnceRepresentative_PerFieldAgreementWithinTheSet(t *testing.T) {
	copyWith := func(mergedAt, firstReviewAt any) map[string]any {
		return map[string]any{"number": "1", "title": "a", "merged_at": mergedAt, "first_review_at": firstReviewAt}
	}
	const merged = "2024-01-02T00:00:00Z"
	const reviewed = "2024-01-01T12:00:00Z"
	cases := []struct {
		name  string
		group []map[string]any
		want  bool
	}{
		{"null then populated", []map[string]any{copyWith(nil, nil), copyWith(merged, nil)}, true},
		{"every copy already populated and agreeing", []map[string]any{copyWith(merged, nil), copyWith(merged, nil)}, true},
		{"every copy null -- still open, not a disagreement", []map[string]any{copyWith(nil, nil), copyWith(nil, nil)}, true},
		{"same instant, different wire form, still one value", []map[string]any{copyWith(nil, nil), copyWith(merged, nil), copyWith("2024-01-02T00:00:00", nil)}, true},
		{"two fields in the set transition together", []map[string]any{copyWith(nil, nil), copyWith(merged, reviewed)}, true},
		{"two different populated values for the same field", []map[string]any{copyWith(nil, nil), copyWith(merged, nil), copyWith("2024-01-03T00:00:00Z", nil)}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, ok := writeOnceRepresentative(c.group, []string{"merged_at", "first_review_at"})
			if ok != c.want {
				t.Fatalf("ok = %v, want %v", ok, c.want)
			}
		})
	}
	if _, ok := writeOnceRepresentative([]map[string]any{
		{"number": "1", "title": "a", "merged_at": nil},
		{"number": "1", "title": "retitled", "merged_at": merged},
	}, []string{"merged_at"}); ok {
		t.Fatal("a disagreement on a field outside the declared set must refuse the group")
	}
}
