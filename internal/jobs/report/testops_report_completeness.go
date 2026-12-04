package report

import (
	"context"
	"fmt"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/teamkeytables"
)

// reportCompletenessApplies is true for a chart of the daily TestOps test rows: each repository day carries
// report_runs, partial_report_runs and unmarked_report_runs (NULL on a day written before the counts existed). The pooled
// suite duration charts read the suite samples of those same repository days, and a lost report drops suites too, so
// they get the note as well; their counts come from the daily rows (completenessRows).
func reportCompletenessApplies(definition metricDefinition) bool {
	return definition.SourceTable == teamkeytables.TestopsTestMetricsDaily.Table
}

// completenessRows is the definition whose source and WHERE read the daily rows of a chart: a pooled chart reads
// samples that hold no counts, so its completeness is read from the daily rows of the same key range, with the owner
// join of a rate chart and without the NOT NULL test of the metric's own column. The daily test rows hold no
// service_id, so a service group or filter reads the whole key range.
func completenessRows(definition metricDefinition) metricDefinition {
	pooled := definition.pooled
	if pooled == nil {
		return definition
	}
	definition.pooled = nil
	definition.allRows = true
	return withRepositoryOwners(definition, pooled.asOf)
}

// reportCompletenessQuery reads the completeness counts of the rows a chart aggregates: the same source (newest live
// row of each repository day) and the same WHERE. A repository day counts once, also when an owner join gives it one
// row per owning team. A day with any NULL count is a day with no completeness record: it adds nothing to the sums.
// The sums carry aliases of their own: ClickHouse resolves a column name to a same-named alias, so sum(report_runs)
// AS report_runs is an aggregate inside an aggregate.
func reportCompletenessQuery(spec ChartSpec, definition metricDefinition) (string, []any, error) {
	source, where, parameters, err := chartSource(spec, completenessRows(definition))
	if err != nil {
		return "", nil, err
	}
	return fmt.Sprintf(`SELECT
        toUInt64(ifNull(sum(report_runs), 0)) AS runs_sum,
        toUInt64(ifNull(sum(partial_report_runs), 0)) AS partial_runs_sum,
        toUInt64(ifNull(sum(unmarked_report_runs), 0)) AS unmarked_runs_sum,
        toUInt64(countIf(report_runs IS NULL OR partial_report_runs IS NULL OR unmarked_report_runs IS NULL)) AS unmeasured_days
    FROM (
        SELECT DISTINCT repo_id, %s AS completeness_day, report_runs, partial_report_runs, unmarked_report_runs
        FROM %s
        WHERE
            %s
    )`, definition.dayColumn(), source, where), parameters, nil
}

// reportCompletenessNote names the partial runs, the unmarked runs and the repository days with no completeness
// record. It is empty when every counted run is complete on a measured day: missing is not complete.
func reportCompletenessNote(runs, partial, unmarked, unmeasuredDays uint64) string {
	var parts []string
	if partial > 0 {
		parts = append(parts, fmt.Sprintf(
			"%d of %d counted runs partial (a test report was lost, so some cases are not counted)", partial, runs))
	}
	if unmarked > 0 {
		parts = append(parts, fmt.Sprintf("%d of %d counted runs unmarked (not known to be complete)", unmarked, runs))
	}
	if unmeasuredDays > 0 {
		noun := "repository days"
		if unmeasuredDays == 1 {
			noun = "repository day"
		}
		parts = append(parts, fmt.Sprintf(
			"%d %s with no completeness record (not measured, not complete)", unmeasuredDays, noun))
	}
	if len(parts) == 0 {
		return ""
	}
	return "Report completeness: " + strings.Join(parts, "; ") + "."
}

// addReportCompletenessNote reads the completeness of a chart of the daily test rows and adds its note to the chart.
// A failed read fails the chart: a chart never reads as complete because its completeness could not be read.
func (adapter *ClickHouseQueryAdapter) addReportCompletenessNote(ctx context.Context, spec ChartSpec, definition metricDefinition, result *ChartResult) error {
	if !reportCompletenessApplies(definition) {
		return nil
	}
	statement, parameters, err := reportCompletenessQuery(spec, definition)
	if err != nil {
		return err
	}
	var runs, partial, unmarked, unmeasuredDays uint64
	if err := adapter.conn.QueryRow(ctx, statement, parameters...).Scan(&runs, &partial, &unmarked, &unmeasuredDays); err != nil {
		logChartFailure(ctx, spec, definition, "report_completeness", err)
		return fmt.Errorf("read report chart completeness: %w", ErrDependencyUnavailable)
	}
	note := reportCompletenessNote(runs, partial, unmarked, unmeasuredDays)
	switch {
	case note == "":
	case result.Note == "":
		result.Note = note
	default:
		result.Note += " " + note
	}
	return nil
}
