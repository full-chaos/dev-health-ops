//go:build integration

package report

import (
	"fmt"
	"testing"
	"time"
)

// testopsCoverageRow is one stored repository-day of testops_coverage_metrics_daily.
type testopsCoverageRow struct {
	line, branch, delta                            float64
	linesTotal, linesCovered, uncovered, regressed float64
}

func (e *pooledEnv) insertTestopsCoverageRow(org, repo, storedTeam string, row testopsCoverageRow) {
	e.t.Helper()
	var team any
	if storedTeam != "" {
		team = storedTeam
	}
	e.exec(`INSERT INTO testops_coverage_metrics_daily (repo_id, day, line_coverage_pct, branch_coverage_pct, lines_total, lines_covered,
    coverage_delta_pct, uncovered_files_count, coverage_regression_count, team_id, service_id, org_id, computed_at)
VALUES (?, '2026-01-02', ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, '2026-01-02 23:00:00')`,
		repo, row.line, row.branch, uint32(row.linesTotal), uint32(row.linesCovered), row.delta, uint32(row.uncovered), uint32(row.regressed), team, org)
}

// testopsCoverageWant is the value of a bucket of rows, or false for no point: the two counts are sums (0 for no row), every
// other key is the mean of the stored values and has no point for no row.
func testopsCoverageWant(metric string, rows []testopsCoverageRow) (float64, bool) {
	value := func(row testopsCoverageRow) float64 {
		switch metric {
		case "line_coverage_pct":
			return row.line
		case "branch_coverage_pct":
			return row.branch
		case "coverage_delta_pct":
			return row.delta
		case "lines_total":
			return row.linesTotal
		case "lines_covered":
			return row.linesCovered
		case "uncovered_files_count":
			return row.uncovered
		default:
			return row.regressed
		}
	}
	var sum float64
	for _, row := range rows {
		sum += value(row)
	}
	if metric == "uncovered_files_count" || metric == "coverage_regression_count" {
		return sum, true
	}
	if len(rows) == 0 {
		return 0, false
	}
	return sum / float64(len(rows)), true
}

func (e *pooledEnv) testopsCoverageChart(org, metric, groupBy, chartType, start, end string, teams ...string) map[string]float64 {
	e.t.Helper()
	adapter := &ClickHouseQueryAdapter{conn: e.conn, now: func() time.Time { return time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC) }}
	result, err := adapter.executeChart(e.ctx, ChartSpec{ChartType: chartType, Metric: metric, GroupBy: groupBy, OrganizationID: org,
		TimeRangeStart: start, TimeRangeEnd: end, FilterTeams: teams})
	if err != nil {
		e.t.Fatalf("%s chart: %v", metric, err)
	}
	if result.SourceTable != "testops_coverage_metrics_daily" {
		e.t.Fatalf("%s chart names %s, want testops_coverage_metrics_daily", metric, result.SourceTable)
	}
	return pointsOf(result)
}

// mustEqualCoverageBuckets holds a chart to exactly the buckets of want; a count of no row is 0 on a scorecard.
func mustEqualCoverageBuckets(t *testing.T, what, metric string, got map[string]float64, want map[string][]testopsCoverageRow, chartType string) {
	t.Helper()
	points := map[string]float64{}
	for key, rows := range want {
		if len(rows) == 0 && chartType != "scorecard" {
			continue
		}
		if value, ok := testopsCoverageWant(metric, rows); ok {
			points[key] = value
		}
	}
	if len(got) != len(points) {
		t.Errorf("%s %s: got %v, want %v", metric, what, got, points)
		return
	}
	for key, value := range points {
		mustEqual(t, metric+" "+what, got, key, value)
	}
}

type testopsCoverageSeed struct {
	org                    string
	rowA, rowB, rowC, rowD testopsCoverageRow
	repoA, repoB, repoC    string
	repoD                  string
}

// seedTestopsCoverageOwnership: team-1 owns A; team-1 and team-2 co-own B (the writer stores team-1); nobody owns C;
// team-old owned D until 2026-02-01 (the writer stores team-old), team-new owns it since. The report runs 2026-03-01.
func seedTestopsCoverageOwnership(e *pooledEnv) testopsCoverageSeed {
	s := testopsCoverageSeed{org: e.newOrg(),
		repoA: "14107000-0000-4000-8000-0000000000a1", repoB: "14107000-0000-4000-8000-0000000000b1",
		repoC: "14107000-0000-4000-8000-0000000000c1", repoD: "14107000-0000-4000-8000-0000000000d1",
		rowA: testopsCoverageRow{80, 60, 1.5, 1000, 800, 3, 1},
		rowB: testopsCoverageRow{50, 40, -2, 400, 200, 7, 2},
		rowC: testopsCoverageRow{30, 20, 0.5, 100, 30, 11, 4},
		rowD: testopsCoverageRow{90, 70, 4, 2000, 1800, 13, 8},
	}
	e.own(s.org, "team-1", s.repoA)
	e.own(s.org, "team-1", s.repoB)
	e.ownAlso(s.org, "team-2", s.repoB, "")
	e.exec(`INSERT INTO repos (id, repo, provider, org_id, created_at, last_synced) VALUES (?, 'acme/0000d1', 'github', ?, now(), now())`, s.repoD, s.org)
	e.exec(`INSERT INTO team_repo_ownership (org_id, provider, team_id, repo_id, repo_full_name, match_type, source, is_primary, specificity, priority, valid_from, valid_to, updated_at) VALUES (?, 'github', 'team-old', ?, 'acme/0000d1', 'exact', 'inferred', 1, 0, 0, '2025-01-01 00:00:00', '2026-02-01 00:00:00', '2025-01-01 00:00:00')`, s.org, s.repoD)
	e.exec(`INSERT INTO team_repo_ownership (org_id, provider, team_id, repo_id, repo_full_name, match_type, source, is_primary, specificity, priority, valid_from, valid_to, updated_at) VALUES (?, 'github', 'team-new', ?, 'acme/0000d1', 'exact', 'inferred', 1, 0, 0, '2026-02-01 00:00:00', NULL, '2026-02-01 00:00:00')`, s.org, s.repoD)
	e.insertTestopsCoverageRow(s.org, s.repoA, "team-1", s.rowA)
	e.insertTestopsCoverageRow(s.org, s.repoB, "team-1", s.rowB)
	e.insertTestopsCoverageRow(s.org, s.repoC, "", s.rowC)
	e.insertTestopsCoverageRow(s.org, s.repoD, "team-old", s.rowD)
	return s
}

// A team of a TestOps coverage chart is the owner of the repository as of the report run, never the stored team_id: a
// team filter keeps the filtered teams' repositories (a shared repository once), a team group is one bucket per owner team
// with a co-owned repository whole in each, an unowned repository is in no team bucket, a team that owned a repository only
// before the run has no row, and the organization chart is unchanged.
func TestRegistryTestopsCoverageTeamIsRepositoryOwnership(t *testing.T) {
	e := startPooledEnv(t)
	s := seedTestopsCoverageOwnership(e)
	of := func(rows ...testopsCoverageRow) []testopsCoverageRow { return rows }
	const start, end = "2026-01-01", "2026-01-06"
	for _, metric := range testopsCoverageStoredKeys {
		chart := func(groupBy, chartType string, teams ...string) map[string]float64 {
			return e.testopsCoverageChart(s.org, metric, groupBy, chartType, start, end, teams...)
		}
		for _, chartType := range []string{"scorecard", "bar"} {
			mustEqualCoverageBuckets(t, chartType+" organization", metric, chart("", chartType), map[string][]testopsCoverageRow{"total": of(s.rowA, s.rowB, s.rowC, s.rowD)}, chartType)
			mustEqualCoverageBuckets(t, chartType+" team-1", metric, chart("", chartType, "team-1"), map[string][]testopsCoverageRow{"total": of(s.rowA, s.rowB)}, chartType)
			mustEqualCoverageBuckets(t, chartType+" co-owner team-2", metric, chart("", chartType, "team-2"), map[string][]testopsCoverageRow{"total": of(s.rowB)}, chartType)
			mustEqualCoverageBuckets(t, chartType+" team-1 and team-2, B once", metric, chart("", chartType, "team-1", "team-2"), map[string][]testopsCoverageRow{"total": of(s.rowA, s.rowB)}, chartType)
			mustEqualCoverageBuckets(t, chartType+" owner at the run team-new", metric, chart("", chartType, "team-new"), map[string][]testopsCoverageRow{"total": of(s.rowD)}, chartType)
			mustEqualCoverageBuckets(t, chartType+" team-old owns no repository at the run", metric, chart("", chartType, "team-old"), map[string][]testopsCoverageRow{"total": {}}, chartType)
		}
		mustEqualCoverageBuckets(t, "team group", metric, chart("team", "bar"),
			map[string][]testopsCoverageRow{"team-1": of(s.rowA, s.rowB), "team-2": of(s.rowB), "team-new": of(s.rowD)}, "bar")
		mustEqualCoverageBuckets(t, "team group with filter team-2", metric, chart("team", "bar", "team-2"),
			map[string][]testopsCoverageRow{"team-2": of(s.rowB)}, "bar")
		// The service group is unchanged: the stored service (NULL here, one "" bucket).
		mustEqualCoverageBuckets(t, "service group", metric, chart("service", "bar"),
			map[string][]testopsCoverageRow{"": of(s.rowA, s.rowB, s.rowC, s.rowD)}, "bar")
	}
}

// A team that owns no repository: the TestOps coverage charts give a count of 0 on a scorecard and no point for a
// percentage or a mean, never a stored row of another team.
func TestRegistryTestopsCoverageTeamWithNoRepository(t *testing.T) {
	e := startPooledEnv(t)
	s := seedTestopsCoverageOwnership(e)
	for _, metric := range testopsCoverageStoredKeys {
		got := e.testopsCoverageChart(s.org, metric, "", "scorecard", "2026-01-01", "2026-01-06", "team-none")
		if want, ok := testopsCoverageWant(metric, nil); ok {
			mustEqual(t, metric+" team with no repository", got, "total", want)
		} else {
			mustHaveNoPoint(t, fmt.Sprintf("%s team with no repository", metric), got)
		}
	}
}

// An organization chart over a window with no row: counts 0, every mean no point, never NaN.
func TestRegistryTestopsCoverageEmptyWindowIsNoPoint(t *testing.T) {
	e := startPooledEnv(t)
	s := seedTestopsCoverageOwnership(e)
	for _, metric := range testopsCoverageStoredKeys {
		for _, chartType := range []string{"scorecard", "trend_delta", "table"} {
			mustEqualCoverageBuckets(t, chartType+" organization, window with no row", metric,
				e.testopsCoverageChart(s.org, metric, "", chartType, "2026-02-01", "2026-02-06"), map[string][]testopsCoverageRow{"total": {}}, "scorecard")
			mustEqualCoverageBuckets(t, chartType+" organization with no row at all", metric,
				e.testopsCoverageChart(e.newOrg(), metric, "", chartType, "2026-01-01", "2026-01-06"), map[string][]testopsCoverageRow{"total": {}}, "scorecard")
		}
	}
}
