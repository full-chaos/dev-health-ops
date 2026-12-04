package analytics

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

func orgSeriesClient(dimRows, orgRows [][]any) *routingFakeClient {
	return (&routingFakeClient{}).
		on("AS numerator", &fakeRowScanner{rows: orgRows}).
		on("AS dimension_value", &fakeRowScanner{rows: dimRows})
}

func TestResolveOneTimeseries_OrgSeriesIsTheCountRateNotTheMeanOfTeams(t *testing.T) {
	// team-a 1/1 = 100%, team-b 1/9 = 11.1%: the mean of the team rates is 55.6%, the org rate 2/10 = 20%.
	client := orgSeriesClient(
		[][]any{
			{mustTime("2026-01-01"), "team-a", 100.0},
			{mustTime("2026-01-01"), "team-b", 11.1},
		},
		[][]any{{mustTime("2026-01-01"), 2.0, 10.0}},
	)
	got, err := resolveOneTimeseries(context.Background(), client, "org-1", tsInput(model.DimensionInputTeam, model.MeasureInputPipelineSuccessRate), false, nil, true)
	if err != nil {
		t.Fatalf("resolveOneTimeseries: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d results, want 2 team series + 1 org series: %+v", len(got), got)
	}
	for _, r := range got[:2] {
		if r.Scope != model.TimeseriesScopeDimension {
			t.Errorf("team series %q scope = %q, want DIMENSION", r.DimensionValue, r.Scope)
		}
	}
	org := got[2]
	if org.Scope != model.TimeseriesScopeOrg || org.DimensionValue != "org" || len(org.Buckets) != 1 || org.Buckets[0].Value == nil {
		t.Fatalf("org series = %+v", org)
	}
	if v := *org.Buckets[0].Value; math.Abs(v-20) > 1e-9 {
		t.Fatalf("org value = %v, want 20 (2/10), not the team mean 55.6", v)
	}
}

func TestResolveOneTimeseries_OrgSeriesNilWhenNoDenominator(t *testing.T) {
	client := orgSeriesClient(nil, [][]any{
		{mustTime("2026-01-01"), 0.0, 0.0},
		{mustTime("2026-01-02"), nil, nil},
	})
	got, err := resolveOneTimeseries(context.Background(), client, "org-1", tsInput(model.DimensionInputTeam, model.MeasureInputCoverageLinePct), false, nil, true)
	if err != nil {
		t.Fatalf("resolveOneTimeseries: %v", err)
	}
	if len(got) != 1 || got[0].Scope != model.TimeseriesScopeOrg || len(got[0].Buckets) != 2 {
		t.Fatalf("got %+v", got)
	}
	for _, b := range got[0].Buckets {
		if b.Value != nil {
			t.Errorf("bucket %v value = %v, want nil (no measurement is not a rate of 0)", b.Date, *b.Value)
		}
	}
}

func TestResolveOneTimeseries_PooledMeasuresServeAnOrgSeries(t *testing.T) {
	for _, m := range []model.MeasureInput{model.MeasureInputPipelineDurationP95, model.MeasureInputPipelineQueueTime, model.MeasureInputTestSuiteDurationP95} {
		client := orgSeriesClient([][]any{{mustTime("2026-01-01"), "team-a", 1.0}}, [][]any{
			{mustTime("2026-01-01"), 160.5, 20.0},
			{mustTime("2026-01-02"), nil, 0.0},
		})
		got, err := resolveOneTimeseries(context.Background(), client, "org-1", tsInput(model.DimensionInputTeam, m), false, nil, true)
		if err != nil {
			t.Fatalf("%s: %v", m, err)
		}
		if len(got) != 2 || got[0].Scope != model.TimeseriesScopeDimension || got[1].Scope != model.TimeseriesScopeOrg {
			t.Fatalf("%s: got %+v, want the DIMENSION series and the ORG series", m, got)
		}
		org := got[1].Buckets
		if len(org) != 2 || org[0].Value == nil || *org[0].Value != 160.5 || org[1].Value != nil {
			t.Fatalf("%s: ORG buckets %+v, want the pooled value unscaled, and nil for a bucket with no sample", m, org)
		}
	}
}

// The ORG statement of a pooled measure reads the same pooled source and expression as the dimension series, under the
// request's filters, with the row bound.
func TestCompileOrgTimeseries_PooledMeasuresReadThePooledSource(t *testing.T) {
	cases := map[Measure]struct{ source, value, samples string }{
		MeasurePipelineDurationP95:  {"FROM ci_pipeline_runs FINAL", "quantileExactInclusive(0.95)(duration_sample)", "count(duration_sample)"},
		MeasurePipelineQueueTime:    {"FROM ci_pipeline_runs FINAL", exactAvg("queue_sample"), "count(queue_sample)"},
		MeasureTestSuiteDurationP95: {"FROM test_suite_results FINAL", "quantileExactInclusive(0.95)(duration_sample)", "count(duration_sample)"},
	}
	filters := &model.FilterInput{Scope: &model.ScopeFilterInput{Level: model.ScopeLevelInputTeam, Ids: []string{"team-a", "team-b"}}}
	for measure, c := range cases {
		req := TimeseriesRequest{Dimension: DimensionTeam, Measure: measure, Interval: BucketIntervalDay,
			StartDate: mustDate(t, "2026-01-01"), EndDate: mustDate(t, "2026-01-08")}
		q, ok, err := CompileOrgTimeseries(req, "org-1", 30, false, filters)
		if err != nil || !ok {
			t.Fatalf("%s: ok=%v err=%v", measure, ok, err)
		}
		for _, want := range []string{c.source, c.value, "toFloat64(" + c.samples + ") AS denominator", "WHERE pooled_samples_stored = 1", "FROM testops_",
			"team_scope_ids", fmt.Sprintf("max_rows_to_read = %d, read_overflow_mode = 'throw'", TestopsPooledMaxRowsToRead)} {
			if !strings.Contains(q.sql, want) {
				t.Errorf("%s: ORG SQL lacks %q:\n%s", measure, want, q.sql)
			}
		}
		for _, stored := range []string{"p95_duration_seconds", "avg_queue_seconds", "suite_duration_p95_seconds", "team_id ="} {
			if strings.Contains(q.sql, stored) {
				t.Errorf("%s: ORG SQL reads %q:\n%s", measure, stored, q.sql)
			}
		}
	}
}

func TestCompileOrgTimeseries_UsesCountsAndIgnoresDimension(t *testing.T) {
	req, err := TimeseriesRequestFromInput(tsInput(model.DimensionInputRepo, model.MeasureInputCoverageLinePct))
	if err != nil {
		t.Fatal(err)
	}
	q, ok, err := CompileOrgTimeseries(req, "org-1", 30, false, nil)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	for _, want := range []string{"lines_covered", "lines_total", "testops_coverage_metrics_daily", "GROUP BY bucket\n"} {
		if !strings.Contains(q.sql, want) {
			t.Errorf("sql lacks %q:\n%s", want, q.sql)
		}
	}
	if strings.Contains(q.sql, "AVG(") || strings.Contains(q.sql, "dimension_value") {
		t.Errorf("org sql must be count-based and not grouped by dimension:\n%s", q.sql)
	}
	if _, ok, _ := CompileOrgTimeseries(req, "org-1", 30, true, nil); ok {
		t.Error("investment path must not compile an org series")
	}
}

func TestCompileOrgTimeseries_AppliesTheRequestsFiltersAndBucket(t *testing.T) {
	in := tsInput(model.DimensionInputTeam, model.MeasureInputPipelineSuccessRate)
	in.Interval = model.BucketIntervalInputWeek
	req, err := TimeseriesRequestFromInput(in)
	if err != nil {
		t.Fatal(err)
	}
	filters := &model.FilterInput{Scope: &model.ScopeFilterInput{Level: model.ScopeLevelInputRepo, Ids: []string{"repo-1"}}}
	q, ok, err := CompileOrgTimeseries(req, "org-1", 30, false, filters)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	for _, want := range []string{"date_trunc('week'", "repo_id IN {scope_ids:Array(String)}", "org_id = {org_id:String}"} {
		if !strings.Contains(q.sql, want) {
			t.Errorf("sql lacks %q:\n%s", want, q.sql)
		}
	}
}

func TestResolveOneTimeseries_OrgFlakeRateDiffersFromMeanOfTeamRates(t *testing.T) {
	// team-a 1 of 1 names flaked = 100%, team-b 1 of 9 = 11.1%: the mean of the team rates is 55.6%, the org rate 2/10 = 20%.
	// Each row ends with the report completeness counts: runs, partial, unmarked, unmeasured days.
	client := orgSeriesClient(
		[][]any{
			{mustTime("2026-01-01"), "team-a", 100.0, uint64(3), uint64(1), uint64(1), uint64(0)},
			{mustTime("2026-01-01"), "team-b", 11.1, uint64(2), uint64(0), uint64(0), uint64(0)},
		},
		[][]any{
			{mustTime("2026-01-01"), 2.0, 10.0, uint64(5), uint64(1), uint64(1), uint64(0)},
			{mustTime("2026-01-02"), 0.0, 0.0, uint64(0), uint64(0), uint64(0), uint64(1)},
		},
	)
	got, err := resolveOneTimeseries(context.Background(), client, "org-1", tsInput(model.DimensionInputTeam, model.MeasureInputTestFlakeRate), false, nil, true)
	if err != nil {
		t.Fatalf("resolveOneTimeseries: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d results, want 2 team series + 1 org series: %+v", len(got), got)
	}
	org := got[2]
	if org.Scope != model.TimeseriesScopeOrg || len(org.Buckets) != 2 || org.Buckets[0].Value == nil {
		t.Fatalf("org series = %+v", org)
	}
	if v := *org.Buckets[0].Value; math.Abs(v-20) > 1e-9 {
		t.Fatalf("org flake rate = %v, want 20 (2/10), not the team mean 55.6", v)
	}
	if org.Buckets[1].Value != nil {
		t.Errorf("a day with no counts has value %v, want nil (unavailable)", *org.Buckets[1].Value)
	}
	wantCompleteness := []struct {
		got  *model.TestOpsReportCompleteness
		want model.TestOpsReportCompleteness
	}{
		{got[0].Buckets[0].ReportCompleteness, model.TestOpsReportCompleteness{ReportRuns: 3, PartialRuns: 1, UnmarkedRuns: 1}},
		{got[1].Buckets[0].ReportCompleteness, model.TestOpsReportCompleteness{ReportRuns: 2}},
		{org.Buckets[0].ReportCompleteness, model.TestOpsReportCompleteness{ReportRuns: 5, PartialRuns: 1, UnmarkedRuns: 1}},
		{org.Buckets[1].ReportCompleteness, model.TestOpsReportCompleteness{UnmeasuredDays: 1}},
	}
	for i, c := range wantCompleteness {
		if c.got == nil || *c.got != c.want {
			t.Errorf("bucket %d reportCompleteness = %+v, want %+v", i, c.got, c.want)
		}
	}
}

func TestCompileOrgTimeseries_FlakeRateBucketIsNilWhenAnyRowLacksCounts(t *testing.T) {
	req, err := TimeseriesRequestFromInput(tsInput(model.DimensionInputTeam, model.MeasureInputTestFlakeRate))
	if err != nil {
		t.Fatal(err)
	}
	q, ok, err := CompileOrgTimeseries(req, "org-1", 30, false, nil)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	for _, want := range []string{"countIf((flake_cases IS NULL OR distinct_cases IS NULL)) > 0, NULL, SUM(flake_cases)", "NULL, SUM(distinct_cases)", "testops_test_metrics_daily"} {
		if !strings.Contains(q.sql, want) {
			t.Errorf("sql lacks %q:\n%s", want, q.sql)
		}
	}
	if strings.Contains(q.sql, "flake_rate") {
		t.Errorf("org sql must not use the stored rate:\n%s", q.sql)
	}
}

// One team recomputed (counts), one not (NULL): the SQL returns NULL sums for the bucket and the series is nil.
func TestResolveOneTimeseries_OrgFlakeRateNilWhenOneTeamNotBackfilled(t *testing.T) {
	client := orgSeriesClient(nil, [][]any{{mustTime("2026-01-01"), nil, nil, uint64(0), uint64(0), uint64(0), uint64(1)}})
	got, err := resolveOneTimeseries(context.Background(), client, "org-1", tsInput(model.DimensionInputTeam, model.MeasureInputTestFlakeRate), false, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Scope != model.TimeseriesScopeOrg || got[0].Buckets[0].Value != nil {
		t.Fatalf("got %+v, want one ORG series with a nil bucket", got)
	}
}

// TEST_SUITE_DURATION_P95 pools suite samples, so its buckets take the report completeness of the TEST_PASS_RATE read of
// the same series and day; a bucket of that read with no pooled bucket adds nothing.
func TestResolveOneTimeseries_PooledSuiteDurationTakesTheDailyRowsCompleteness(t *testing.T) {
	const dailyDimension = "AS value,\n    toUInt64(ifNull(sum(report_runs)"
	const dailyOrg = "AS denominator,\n    toUInt64(ifNull(sum(report_runs)"
	client := (&routingFakeClient{}).
		on(dailyDimension, &fakeRowScanner{rows: [][]any{
			{mustTime("2026-01-01"), "team-a", 90.0, uint64(3), uint64(1), uint64(1), uint64(0)},
			{mustTime("2026-01-02"), "team-a", 90.0, uint64(0), uint64(0), uint64(0), uint64(1)},
			{mustTime("2026-01-03"), "team-a", 90.0, uint64(9), uint64(9), uint64(0), uint64(0)},
		}}).
		on(dailyOrg, &fakeRowScanner{rows: [][]any{
			{mustTime("2026-01-01"), 9.0, 10.0, uint64(3), uint64(1), uint64(1), uint64(0)},
			{mustTime("2026-01-02"), 9.0, 10.0, uint64(0), uint64(0), uint64(0), uint64(1)},
		}}).
		on("AS numerator", &fakeRowScanner{rows: [][]any{
			{mustTime("2026-01-01"), 12.5, 1.0},
			{mustTime("2026-01-02"), 12.5, 1.0},
		}}).
		on("AS dimension_value", &fakeRowScanner{rows: [][]any{
			{mustTime("2026-01-01"), "team-a", 12.5},
			{mustTime("2026-01-02"), "team-a", 12.5},
		}})
	got, err := resolveOneTimeseries(context.Background(), client, "org-1", tsInput(model.DimensionInputTeam, model.MeasureInputTestSuiteDurationP95), false, nil, true)
	if err != nil {
		t.Fatalf("resolveOneTimeseries: %v", err)
	}
	if len(got) != 2 || len(got[0].Buckets) != 2 || len(got[1].Buckets) != 2 {
		t.Fatalf("got %+v, want one team series and the org series of two buckets each", got)
	}
	for i, series := range got {
		first, second := series.Buckets[0].ReportCompleteness, series.Buckets[1].ReportCompleteness
		if first == nil || *first != (model.TestOpsReportCompleteness{ReportRuns: 3, PartialRuns: 1, UnmarkedRuns: 1}) {
			t.Errorf("series %d first bucket reportCompleteness = %+v, want 3 runs, 1 partial, 1 unmarked", i, first)
		}
		if second == nil || *second != (model.TestOpsReportCompleteness{UnmeasuredDays: 1}) {
			t.Errorf("series %d second bucket reportCompleteness = %+v, want 1 unmeasured day", i, second)
		}
	}
}

// A failed completeness read fails the series: a bucket never reads as complete because its completeness was not read.
func TestResolveOneTimeseries_PooledSuiteDurationFailsWhenItsCompletenessReadFails(t *testing.T) {
	client := (&routingFakeClient{}).
		onErr("toUInt64(ifNull(sum(report_runs)", errors.New("completeness read failed")).
		on("AS dimension_value", &fakeRowScanner{rows: [][]any{{mustTime("2026-01-01"), "team-a", 12.5}}})
	if _, err := resolveOneTimeseries(context.Background(), client, "org-1", tsInput(model.DimensionInputTeam, model.MeasureInputTestSuiteDurationP95), false, nil, false); err == nil {
		t.Fatal("resolveOneTimeseries served the series although its completeness read failed")
	}
}

// Every other measure, and the investment path, carries no completeness: the field is not applicable there.
func TestTimeseriesReportCompletenessOnlyForTheTestMeasures(t *testing.T) {
	req := func(measure Measure) TimeseriesRequest {
		return TimeseriesRequest{Dimension: DimensionRepo, Measure: measure, Interval: BucketIntervalDay, StartDate: mustGraphQLDate("2026-01-01"), EndDate: mustGraphQLDate("2026-01-07")}
	}
	for _, input := range model.AllMeasureInput {
		measure, err := measureFromInput(input)
		if err != nil {
			t.Fatal(err)
		}
		want := measure == MeasureTestPassRate || measure == MeasureTestFailureRate || measure == MeasureTestFlakeRate
		if q, err := CompileTimeseries(req(measure), "org-1", 30, false, nil); err == nil {
			if q.completeness != want || strings.Contains(q.sql, "completeness_runs") != want {
				t.Errorf("%s: dimension read carries completeness %v, want %v", measure, q.completeness, want)
			}
		}
		if q, ok, err := CompileOrgTimeseries(req(measure), "org-1", 30, false, nil); err == nil && ok {
			if q.completeness != want || strings.Contains(q.sql, "completeness_runs") != want {
				t.Errorf("%s: org read carries completeness %v, want %v", measure, q.completeness, want)
			}
		}
		if q, err := CompileTimeseries(req(measure), "org-1", 30, true, nil); err == nil && q.completeness {
			t.Errorf("%s: the investment path carries completeness", measure)
		}
		_, pooled := reportCompletenessReadMeasure(measure, false)
		if pooled != (measure == MeasureTestSuiteDurationP95) {
			t.Errorf("%s: pooled completeness read %v", measure, pooled)
		}
	}
}
