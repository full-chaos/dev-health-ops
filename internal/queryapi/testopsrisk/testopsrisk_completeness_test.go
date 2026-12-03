package testopsrisk

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// completenessOf reads the two completeness fields from the JSON the result serves; a missing key is reported as absent.
func completenessOf(t *testing.T, got *model.TestOpsRiskResult) (partial any, unknown any) {
	t.Helper()
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	partial, ok := m["releaseConfidencePartial"]
	if !ok {
		partial = "absent"
	}
	unknown, ok = m["releaseConfidenceUnknownFactors"]
	if !ok {
		unknown = "absent"
	}
	return partial, unknown
}

func factorsOf(v any) any {
	list, ok := v.([]any)
	if !ok {
		return v
	}
	out := []string{}
	for _, item := range list {
		out = append(out, item.(string))
	}
	return out
}

// The completeness fields are read from the unknown-factor counts of the latest day that has a release confidence.
func TestResolve_ReleaseConfidenceCompletenessFollowsTheLatestConfidenceDay(t *testing.T) {
	day1 := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
	day2 := day1.AddDate(0, 0, 1)
	zero, one := uint64(0), uint64(1)
	// columns: day, confidence, drag, 4 drag parts, partial_rows, stability, unknown pipeline, tests, coverage, flake rows
	row := func(day *time.Time, conf any, pipeline, tests, coverage, flake *uint64) []any {
		return []any{day, conf, nil, nil, nil, nil, nil, nil, nil, pipeline, tests, coverage, flake}
	}
	closed := map[string]bool{"coverage": true, "flake": true, "pipeline": true, "tests": true}
	for _, c := range []struct {
		name    string
		rows    [][]any
		partial bool
		unknown []string
	}{
		{"all four factors known", [][]any{row(&day1, 0.5, &zero, &zero, &zero, &zero)}, false, []string{}},
		{"unknown coverage", [][]any{row(&day1, 0.5, &zero, &zero, &one, &zero)}, true, []string{"coverage"}},
		{"every factor unknown, sorted", [][]any{row(&day1, 0.5, &one, &one, &one, &one)}, true, []string{"coverage", "flake", "pipeline", "tests"}},
		{"earlier day unknown, latest known", [][]any{row(&day1, 0.5, &zero, &zero, &one, &zero), row(&day2, 0.6, &zero, &zero, &zero, &zero)}, false, []string{}},
		{"latest day unknown, earlier known", [][]any{row(&day1, 0.5, &zero, &zero, &zero, &zero), row(&day2, 0.6, &zero, &one, &zero, &zero)}, true, []string{"tests"}},
		{"a later day with no confidence is skipped", [][]any{row(&day1, 0.5, &zero, &zero, &one, &zero), row(&day2, nil, nil, nil, nil, nil)}, true, []string{"coverage"}},
		{"no confidence value", [][]any{row(&day1, nil, nil, nil, nil, nil)}, false, []string{}},
		{"no row", nil, false, []string{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := Resolve(context.Background(), &fakeClient{daily: c.rows}, "o", model.TestOpsRiskInput{StartDate: date("2026-01-01"), EndDate: date("2026-01-31")}, false)
			if err != nil {
				t.Fatal(err)
			}
			partial, unknown := completenessOf(t, got)
			if partial != c.partial {
				t.Errorf("releaseConfidencePartial = %v, want %v", partial, c.partial)
			}
			if gotFactors := factorsOf(unknown); !reflect.DeepEqual(gotFactors, c.unknown) {
				t.Errorf("releaseConfidenceUnknownFactors = %v, want %v", gotFactors, c.unknown)
			}
			if tokens, ok := factorsOf(unknown).([]string); ok {
				for _, token := range tokens {
					if !closed[token] {
						t.Errorf("token %q is outside the closed set coverage, flake, pipeline, tests", token)
					}
				}
			}
		})
	}
}

// A factor that is NULL in factors_json (JSON null or a missing key: the old row shape) is unknown, never 0: the statement reads
// each one as Nullable(Float64) and does not default it.
func TestDailyStatementReadsEachFactorAsNullable(t *testing.T) {
	for _, key := range []string{"pipeline_success_rate", "test_pass_rate", "coverage_pct", "flake_rate"} {
		want := "JSONExtract(factors_json, '" + key + "', 'Nullable(Float64)')"
		if !strings.Contains(dailyQuery, want) {
			t.Errorf("the daily statement does not contain %s", want)
		}
	}
	for _, banned := range []string{"ifNull(JSONExtract", "coalesce(JSONExtract", "JSONExtractFloat(factors_json"} {
		if strings.Contains(dailyQuery, banned) {
			t.Errorf("the daily statement defaults a factor: %s", banned)
		}
	}
}
