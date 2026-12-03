package testopsrisk

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// tolerantRows scans the columns the caller asks for and drops the rest, so a cell written for a wider row fails on its
// assertion, never on a scan panic.
type tolerantRows struct{ fakeRows }

func (r *tolerantRows) Scan(dest ...any) error {
	row := r.rows[r.i-1]
	if len(row) > len(dest) {
		r.rows[r.i-1] = row[:len(dest)]
	}
	return r.fakeRows.Scan(dest...)
}

type tolerantClient struct{ daily [][]any }

func (c *tolerantClient) Query(_ context.Context, st string, _ []clickhouse.Binding) (clickhouse.RowScanner, error) {
	if strings.Contains(st, "release_daily") {
		return &tolerantRows{fakeRows{rows: c.daily}}, nil
	}
	return &fakeRows{}, nil
}

func reportCompletenessOf(t *testing.T, got *model.TestOpsRiskResult) any {
	t.Helper()
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	value, ok := m["testReportCompleteness"]
	if !ok {
		return "absent"
	}
	return value
}

// CHAOS-14847: the answer names the partial and unmarked runs behind the test_pass_rate factor of the latest confidence day,
// and the repository rows of that day with a pass rate and no counts (stored before the counts).
func TestResolve_TestReportCompletenessNamesPartialAndUnmarkedRuns(t *testing.T) {
	day := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
	zero := uint64(0)
	// columns: day, confidence, drag, 4 drag parts, partial_rows, stability, 4 unknown rows, runs, partial, unmarked, unmeasured rows
	row := []any{&day, 0.5, nil, nil, nil, nil, nil, nil, nil, &zero, &zero, &zero, &zero,
		uint64(3), uint64(1), uint64(1), uint64(2)}
	got, err := Resolve(context.Background(), &tolerantClient{daily: [][]any{row}}, "o",
		model.TestOpsRiskInput{StartDate: date("2026-01-01"), EndDate: date("2026-01-31")}, false)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"reportRuns": float64(3), "partialRuns": float64(1), "unmarkedRuns": float64(1), "unmeasuredDays": float64(2)}
	gotValue, _ := reportCompletenessOf(t, got).(map[string]any)
	for key, w := range want {
		if gotValue[key] != w {
			t.Errorf("testReportCompleteness = %v, want %v", reportCompletenessOf(t, got), want)
			break
		}
	}
}

func TestResolve_TestReportCompletenessIsZeroWhenThereIsNoConfidence(t *testing.T) {
	got, err := Resolve(context.Background(), &tolerantClient{}, "o",
		model.TestOpsRiskInput{StartDate: date("2026-01-01"), EndDate: date("2026-01-31")}, false)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"reportRuns": float64(0), "partialRuns": float64(0), "unmarkedRuns": float64(0), "unmeasuredDays": float64(0)}
	gotValue, _ := reportCompletenessOf(t, got).(map[string]any)
	for key, w := range want {
		if gotValue[key] != w {
			t.Errorf("testReportCompleteness = %v, want %v", reportCompletenessOf(t, got), want)
			break
		}
	}
}

var reportRunKeys = []string{"report_runs", "partial_report_runs", "unmarked_report_runs"}

// defaultedReportRunKeys names the report-run keys the statement reads without the Nullable type or through a default: an
// absent key is not measured, and a default would read it as 0.
func defaultedReportRunKeys(statement string) []string {
	var bad []string
	for _, key := range reportRunKeys {
		read := "JSONExtract(factors_json, '" + key + "', 'Nullable(Int64)')"
		if !strings.Contains(statement, read) ||
			strings.Contains(statement, "ifNull("+read) || strings.Contains(statement, "coalesce("+read) {
			bad = append(bad, key)
		}
	}
	return bad
}

func TestDailyStatementReadsReportRunKeysAsNullable(t *testing.T) {
	if bad := defaultedReportRunKeys(dailyQuery); len(bad) > 0 {
		t.Errorf("the daily statement does not read these keys as Nullable(Int64) with no default: %v", bad)
	}
}

// Mutant: wrapping each read in ifNull must be seen by the check above.
func TestDailyStatementReportRunDefaultMutantIsSeen(t *testing.T) {
	mutated := dailyQuery
	for _, key := range reportRunKeys {
		read := "JSONExtract(factors_json, '" + key + "', 'Nullable(Int64)')"
		mutated = strings.ReplaceAll(mutated, read, "ifNull("+read+", 0)")
	}
	if !strings.Contains(mutated, "ifNull(JSONExtract(factors_json, 'report_runs'") {
		t.Fatal("the daily statement has no report_runs read to mutate")
	}
	if bad := defaultedReportRunKeys(mutated); len(bad) != len(reportRunKeys) {
		t.Errorf("the ifNull mutant was seen on %v, want all of %v", bad, reportRunKeys)
	}
}
