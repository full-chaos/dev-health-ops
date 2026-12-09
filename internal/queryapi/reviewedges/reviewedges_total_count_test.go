package reviewedges

import (
	"context"
	"strings"
	"testing"
	"time"
)

// CHAOS-7786: totalCount is the number of deduplicated (pair, day) rows the filters match, not
// the number returned, and truncated says the list was cut. CHAOS-15180: the total is a window
// count of the page's own statement, over its rows before the ORDER BY and the LIMIT.

func norm(statement string) string { return strings.Join(strings.Fields(statement), " ") }

func rowsFor(n int) [][]any {
	day := time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC)
	rows := make([][]any, n)
	for i := range rows {
		rows[i] = []any{"rev", "auth", uint32(n - i), day, "repo-a"}
	}
	return rows
}

func resolveWith(t *testing.T, client *fakeClient, scope Scope, limit int) (int, bool, int) {
	t.Helper()
	got, err := ResolveScoped(context.Background(), client, "org-1", mustDate(t, "2026-08-01"), mustDate(t, "2026-08-31"), scope, limit)
	if err != nil {
		t.Fatalf("ResolveScoped: %v", err)
	}
	return got.TotalCount, got.Truncated, len(got.Edges)
}

func TestTotalCount_IsTheWindowCountNotTheReturnedRows(t *testing.T) {
	total := uint64(1820)
	client := &fakeClient{response: &fakeRowScanner{rows: rowsFor(3)}, total: &total}
	gotTotal, truncated, returned := resolveWith(t, client, Scope{}, 3)
	if gotTotal != 1820 || returned != 3 || !truncated {
		t.Fatalf("total=%d truncated=%v returned=%d, want 1820/true/3", gotTotal, truncated, returned)
	}
}

func TestTruncated_IsFalseWhenEveryRowIsReturned(t *testing.T) {
	// Exactly at the cap: 3 rows available, limit 3: nothing is cut.
	total := uint64(3)
	client := &fakeClient{response: &fakeRowScanner{rows: rowsFor(3)}, total: &total}
	gotTotal, truncated, returned := resolveWith(t, client, Scope{}, 3)
	if gotTotal != 3 || returned != 3 || truncated {
		t.Fatalf("total=%d truncated=%v returned=%d, want 3/false/3 (a list that is not cut must not say it is)", gotTotal, truncated, returned)
	}
	// And one more available than the cap is cut.
	total = 4
	client = &fakeClient{response: &fakeRowScanner{rows: rowsFor(3)}, total: &total}
	if _, truncated, _ := resolveWith(t, client, Scope{}, 3); !truncated {
		t.Error("4 rows available with a cap of 3 must be truncated")
	}
}

func TestTotalCount_EmptyResultIsZeroAndNotTruncated(t *testing.T) {
	client := &fakeClient{response: &fakeRowScanner{rows: nil}}
	gotTotal, truncated, returned := resolveWith(t, client, Scope{}, 500)
	if gotTotal != 0 || returned != 0 || truncated {
		t.Fatalf("total=%d truncated=%v returned=%d, want 0/false/0", gotTotal, truncated, returned)
	}
}

// The total must count the same rows the list is cut from: same org, window, repo and team
// filters, same dedup, for every kind of scope. It is a column of the outer SELECT of the one
// statement, so it counts the rows before the ORDER BY and the LIMIT.
func TestTotalCount_IsAWindowOverTheRowsBeforeTheLimit(t *testing.T) {
	scopes := map[string]Scope{
		"no scope":    {},
		"repo scope":  {RepoIDs: []string{"repo-a", "repo-b"}},
		"team scope":  {TeamIDs: []string{"team-a"}},
		"repo + team": {RepoIDs: []string{"repo-a"}, TeamIDs: []string{"team-a"}},
		"team + asOf": {TeamIDs: []string{"team-a"}, AsOf: time.Date(2026, 8, 15, 0, 0, 0, 0, time.UTC)},
	}
	for name, scope := range scopes {
		t.Run(name, func(t *testing.T) {
			client := &fakeClient{response: &fakeRowScanner{rows: rowsFor(1)}}
			resolveWith(t, client, scope, 500)
			if client.edgeReads != 1 {
				t.Fatalf("review_edges_daily read %d times, want once", client.edgeReads)
			}
			s := norm(client.statement)
			column := norm(totalCountColumn)
			if strings.Count(s, column) != 1 || strings.Count(s, "count()") != 1 {
				t.Fatalf("the statement must hold the window total once and no other count: %s", s)
			}
			at := strings.Index(s, column)
			from := strings.Index(s, "FROM (")
			orderBy := strings.LastIndex(s, "ORDER BY")
			limit := strings.LastIndex(s, "LIMIT {limit_n:UInt64}")
			if !(strings.HasPrefix(s, "SELECT ") && at < from && from < orderBy && orderBy < limit) {
				t.Errorf("the total must be a column of the outer SELECT, before its ORDER BY and LIMIT: at=%d from=%d orderBy=%d limit=%d: %s", at, from, orderBy, limit, s)
			}
		})
	}
}
