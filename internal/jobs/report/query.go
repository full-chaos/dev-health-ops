package report

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/rowview"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

type ReportDefinition struct {
	Plan   Plan
	Charts []ChartSpec
}

type ReportLoader interface {
	Load(context.Context, QueryInput) (ReportDefinition, error)
}

type PostgresReportLoader struct {
	pool *pgxpool.Pool
	now  func() time.Time
}

func NewPostgresReportLoader(pool *pgxpool.Pool) (*PostgresReportLoader, error) {
	if pool == nil {
		return nil, ErrDependencyUnavailable
	}
	return &PostgresReportLoader{pool: pool, now: time.Now}, nil
}

func (loader *PostgresReportLoader) Load(ctx context.Context, input QueryInput) (ReportDefinition, error) {
	if loader == nil || loader.pool == nil || loader.now == nil || input.ReportID == "" || input.RunID == "" {
		return ReportDefinition{}, ErrDependencyUnavailable
	}
	var planJSON, parametersJSON []byte
	var organizationID string
	err := loader.pool.QueryRow(ctx, `
SELECT report.report_plan, report.parameters, report.org_id
FROM public.saved_reports AS report
JOIN public.report_runs AS run ON run.report_id = report.id
WHERE report.id = $1::uuid AND run.id = $2::uuid
  AND report.is_active = TRUE AND run.status = 'running'`,
		input.ReportID, input.RunID).Scan(&planJSON, &parametersJSON, &organizationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReportDefinition{}, ErrContractMismatch
	}
	if err != nil {
		return ReportDefinition{}, fmt.Errorf("load saved report: %w", ErrDependencyUnavailable)
	}
	definition, err := decodeReportDefinition(input.ReportID, organizationID, planJSON, parametersJSON, loader.now().UTC())
	if err == nil {
		warnUnknownConfidence(ctx, definition.Plan.PlanID, definition.Plan.ConfidenceThreshold)
	}
	return definition, err
}

type wirePlan struct {
	PlanID              string          `json:"plan_id"`
	ReportType          string          `json:"report_type"`
	Audience            string          `json:"audience"`
	ScopeTeams          []string        `json:"scope_teams"`
	ScopeRepos          []string        `json:"scope_repos"`
	ScopeServices       []string        `json:"scope_services"`
	TimeRangeStart      string          `json:"time_range_start"`
	TimeRangeEnd        string          `json:"time_range_end"`
	ComparisonPeriod    string          `json:"comparison_period"`
	Sections            []string        `json:"sections"`
	RequestedMetrics    []string        `json:"requested_metrics"`
	ConfidenceThreshold string          `json:"confidence_threshold"`
	CreatedAt           string          `json:"created_at"`
	OrganizationID      string          `json:"org_id"`
	ChartSpecs          []wireChartSpec `json:"chart_specs"`
}

type wireChartSpec struct {
	ChartID        string   `json:"chart_id"`
	PlanID         string   `json:"plan_id"`
	ChartType      string   `json:"chart_type"`
	Metric         string   `json:"metric"`
	GroupBy        *string  `json:"group_by"`
	FilterTeams    []string `json:"filter_teams"`
	FilterRepos    []string `json:"filter_repos"`
	TimeRangeStart string   `json:"time_range_start"`
	TimeRangeEnd   string   `json:"time_range_end"`
	Title          *string  `json:"title"`
	OrganizationID string   `json:"org_id"`
}

// confidenceLevels are the confidence thresholds a plan names. A stored plan with another value still runs and the
// footer shows it as stored (escaped); warnUnknownConfidence only tells an operator.
var confidenceLevels = map[string]bool{"direct_fact": true, "inferred": true, "hypothesis": true}

const unknownConfidenceCounterName = "dev_health_report_plan_unknown_confidence_total"

var unknownConfidenceCounter = func() metric.Int64Counter {
	counter, err := otel.Meter("github.com/full-chaos/dev-health-ops/internal/jobs/report").Int64Counter(
		unknownConfidenceCounterName,
		metric.WithDescription("Report runs whose stored plan names a confidence level outside the known set."))
	if err != nil {
		counter, _ = otel.GetMeterProvider().Meter("noop").Int64Counter(unknownConfidenceCounterName)
	}
	return counter
}()

const unchartedStoredSpecCounterName = "dev_health_report_plan_uncharted_stored_spec_total"

var unchartedStoredSpecCounter = func() metric.Int64Counter {
	counter, err := otel.Meter("github.com/full-chaos/dev-health-ops/internal/jobs/report").Int64Counter(
		unchartedStoredSpecCounterName,
		metric.WithDescription("Stored chart specs dropped at decode because their metric is not a registry key."))
	if err != nil {
		counter, _ = otel.GetMeterProvider().Meter("noop").Int64Counter(unchartedStoredSpecCounterName)
	}
	return counter
}()

// warnUnchartedStoredSpec logs one WARN (plan id and the reason, never the metric name) and counts a stored chart spec
// whose metric is not an exact registry key. The run goes on and the report lists the name as uncharted.
func warnUnchartedStoredSpec(planID string) {
	slog.Warn("stored chart spec dropped", "plan_id", planID, "reason", unchartedNoMetric)
	unchartedStoredSpecCounter.Add(context.Background(), 1)
}

// warnUnknownConfidence logs one WARN (plan id, never the value) and counts a stored plan whose confidence level is unknown.
func warnUnknownConfidence(ctx context.Context, planID, level string) {
	if confidenceLevels[level] {
		return
	}
	slog.WarnContext(ctx, "unknown confidence level", "plan_id", planID)
	unknownConfidenceCounter.Add(ctx, 1)
}

func decodeReportDefinition(
	reportID, organizationID string,
	planJSON, parametersJSON []byte,
	now time.Time,
) (ReportDefinition, error) {
	var plan wirePlan
	var uncharted []UnchartedMetric
	if len(planJSON) > 0 && string(planJSON) != "null" && string(planJSON) != "{}" {
		if err := json.Unmarshal(planJSON, &plan); err != nil {
			return ReportDefinition{}, fmt.Errorf("decode report plan: %w", ErrContractMismatch)
		}
		if len(plan.ChartSpecs) == 0 {
			uncharted = savedPlanUncharted(plan)
		}
	} else {
		var parameters map[string]any
		if len(parametersJSON) > 0 {
			if err := json.Unmarshal(parametersJSON, &parameters); err != nil {
				return ReportDefinition{}, fmt.Errorf("decode report parameters: %w", ErrContractMismatch)
			}
		}
		plan = defaultWirePlan(reportID, organizationID, parameters, now)
		plan.ChartSpecs, uncharted = defaultChartSpecs(plan)
	}
	if plan.PlanID == "" || plan.ReportType == "" {
		return ReportDefinition{}, ErrContractMismatch
	}
	if plan.OrganizationID == "" {
		plan.OrganizationID = organizationID
	}
	if plan.OrganizationID != organizationID {
		return ReportDefinition{}, ErrContractMismatch
	}
	createdAt := now
	if plan.CreatedAt != "" {
		parsed, err := time.Parse(time.RFC3339Nano, plan.CreatedAt)
		if err != nil {
			return ReportDefinition{}, ErrContractMismatch
		}
		createdAt = parsed.UTC()
	}
	result := ReportDefinition{Plan: Plan{
		PlanID: plan.PlanID, ReportType: plan.ReportType, Audience: plan.Audience,
		ScopeTeams: distinctTeamIDs(plan.ScopeTeams), ScopeRepos: append([]string(nil), plan.ScopeRepos...),
		ScopeServices: append([]string(nil), plan.ScopeServices...), TimeRangeStart: plan.TimeRangeStart,
		TimeRangeEnd: plan.TimeRangeEnd, ComparisonPeriod: plan.ComparisonPeriod,
		Sections: append([]string(nil), plan.Sections...), RequestedMetrics: append([]string(nil), plan.RequestedMetrics...),
		ConfidenceThreshold: plan.ConfidenceThreshold, CreatedAt: createdAt, OrganizationID: plan.OrganizationID,
		UnchartedMetrics: uncharted,
	}}
	if result.Plan.ConfidenceThreshold == "" {
		result.Plan.ConfidenceThreshold = "direct_fact"
	}
	named := map[string]bool{}
	for _, entry := range uncharted {
		named[entry.Label] = true
	}
	for _, chart := range plan.ChartSpecs {
		groupBy, title := "", ""
		if chart.GroupBy != nil {
			groupBy = *chart.GroupBy
		}
		if chart.Title != nil {
			title = *chart.Title
		}
		if chart.PlanID != plan.PlanID || chart.ChartID == "" || chart.Metric == "" {
			return ReportDefinition{}, ErrContractMismatch
		}
		if chart.OrganizationID == "" {
			chart.OrganizationID = organizationID
		}
		if chart.OrganizationID != organizationID {
			return ReportDefinition{}, ErrContractMismatch
		}
		if _, registered := supportedMetrics[chart.Metric]; !registered {
			warnUnchartedStoredSpec(chart.PlanID)
			if strings.TrimSpace(chart.Metric) != "" && !named[chart.Metric] {
				named[chart.Metric] = true
				result.Plan.UnchartedMetrics = append(result.Plan.UnchartedMetrics, UnchartedMetric{Label: chart.Metric, Reason: unchartedNoMetric})
			}
			continue
		}
		result.Charts = append(result.Charts, ChartSpec{
			ChartID: chart.ChartID, PlanID: chart.PlanID, ChartType: chart.ChartType, Metric: chart.Metric,
			GroupBy: groupBy, FilterTeams: distinctTeamIDs(chart.FilterTeams),
			FilterRepos: append([]string(nil), chart.FilterRepos...), TimeRangeStart: chart.TimeRangeStart,
			TimeRangeEnd: chart.TimeRangeEnd, Title: title, OrganizationID: chart.OrganizationID,
		})
	}
	return result, nil
}

// distinctTeamIDs is a team filter as a set: each id once, in the order of its
// first use, compared as the team_id IN predicate compares ids (exact strings; a
// blank id is an id). The request's team filter is built here once, so the
// one-team view gate, the SQL and the scope read the same set (CHAOS-14353).
func distinctTeamIDs(ids []string) []string {
	var out []string
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, repeated := seen[id]; repeated {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

const (
	reportTypeWeeklyHealth  = "weekly_health"
	reportTypeMonthlyReview = "monthly_review"
)

// builtinReportTypes holds every report type the product builds (defaultWirePlan); only these keys show title-cased.
var builtinReportTypes = map[string]struct{}{reportTypeWeeklyHealth: {}, reportTypeMonthlyReview: {}}

func defaultWirePlan(reportID, organizationID string, parameters map[string]any, now time.Time) wirePlan {
	days := 7
	switch parameters["dateRange"] {
	case "last_24_hours":
		days = 1
	case "last_30_days":
		days = 30
	case "last_90_days":
		days = 90
	}
	end := now.Format(time.DateOnly)
	start := now.AddDate(0, 0, -days).Format(time.DateOnly)
	reportType, comparison := reportTypeWeeklyHealth, "prior_week"
	if days > 7 {
		reportType, comparison = reportTypeMonthlyReview, "prior_month"
	}
	plan := wirePlan{
		PlanID: "auto-" + reportID, ReportType: reportType, Audience: "team_lead",
		TimeRangeStart: start, TimeRangeEnd: end, ComparisonPeriod: comparison,
		Sections:            []string{"summary", "delivery", "quality", "wellbeing"},
		ConfidenceThreshold: "direct_fact", OrganizationID: organizationID,
	}
	plan.RequestedMetrics = stringSlice(parameters["metrics"])
	switch parameters["scope"] {
	case "team":
		plan.ScopeTeams = stringSlice(parameters["team_ids"])
	case "repo":
		plan.ScopeRepos = stringSlice(parameters["repo_ids"])
	}
	return plan
}

func stringSlice(value any) []string {
	values, ok := value.([]any)
	if !ok {
		return nil
	}
	result := make([]string, 0, len(values))
	for _, item := range values {
		if text, ok := item.(string); ok {
			result = append(result, text)
		}
	}
	return result
}

type ClickHouseQueryAdapter struct {
	loader ReportLoader
	conn   driver.Conn
	// dedupObserver is optional (CHAOS-4140) and stays nil unless
	// SetDedupObserver is called -- every existing construction of this
	// adapter (tests, and production before this change) keeps working
	// with the dedup guard itself unaffected; only its telemetry is gated
	// on this being set.
	dedupObserver jobruntime.ReportDedupGuardObserver
	// now is the instant a pooled chart reads the team owners at; nil is time.Now.
	now func() time.Time
}

func (adapter *ClickHouseQueryAdapter) asOf() time.Time {
	if adapter.now != nil {
		return adapter.now()
	}
	return time.Now()
}

func NewClickHouseQueryAdapter(loader ReportLoader, conn driver.Conn) (*ClickHouseQueryAdapter, error) {
	if loader == nil || conn == nil {
		return nil, ErrDependencyUnavailable
	}
	return &ClickHouseQueryAdapter{loader: loader, conn: conn}, nil
}

// SetDedupObserver wires the report dedup-guard counter (CHAOS-4140). Optional:
// production wiring calls this after construction (see
// NewProductionRuntimeAdapters); a nil observer (the default) makes
// executeChart skip the companion count query entirely, so this adds no cost
// to a caller that never wires it.
func (adapter *ClickHouseQueryAdapter) SetDedupObserver(observer jobruntime.ReportDedupGuardObserver) {
	adapter.dedupObserver = observer
}

func (adapter *ClickHouseQueryAdapter) Query(ctx context.Context, input QueryInput) (QueryResult, error) {
	if adapter == nil || adapter.loader == nil || adapter.conn == nil {
		return QueryResult{}, ErrDependencyUnavailable
	}
	definition, err := adapter.loader.Load(ctx, input)
	if err != nil {
		return QueryResult{}, err
	}
	if err := validateChartMetrics(ctx, definition.Charts); err != nil {
		return QueryResult{}, err
	}
	result := QueryResult{Plan: definition.Plan, Metadata: map[string]string{"renderer_version": "reports.v1"}}
	// One owners instant for the whole report: two charts never put one repository under two owners.
	at := adapter.asOf()
	pinned := *adapter
	pinned.now = func() time.Time { return at }
	for _, spec := range definition.Charts {
		chart, err := pinned.executeChart(ctx, spec)
		if err != nil {
			return QueryResult{}, err
		}
		result.Charts = append(result.Charts, chart)
	}
	return result, nil
}

type metricDefinition struct {
	CanonicalName string   `json:"canonical_name"`
	DisplayName   string   `json:"display_name"`
	Unit          string   `json:"unit"`
	Dimensions    []string `json:"dimensions"`
	SourceTable   string   `json:"source_table"`
	// Numerator/Denominator (CHAOS-4329) are the table-local additive
	// columns a ratio metric recomputes from when its source table can
	// yield more than one physical row per chart key (team_metrics_daily
	// gained repo_id: a team owning N repos writes N rows). Empty for
	// every metric whose source table stays single-row-per-key -- see
	// metricDefinition.numeratorDenominator's caller in buildChartQuery.
	Numerator   string `json:"numerator,omitempty"`
	Denominator string `json:"denominator,omitempty"`
	// ValueKind is not part of the registry artifact (that file mirrors the
	// Python registry, and tests/reports/test_metric_registry_export.py holds
	// it equal). It is set at load from nonNumericMetrics: "numeric" for every
	// metric that is not named there.
	ValueKind string `json:"-"`
	// rule is set by withChartRule, never by the registry: the aggregate of
	// a metric that is a rule over the stored counts of SourceTable.
	rule string
	// pooled is set by withPooledChart, never by the registry: the metric is taken over the raw samples of its runs.
	pooled *pooledChart
	// allRows is set by completenessRows: every stored row of the key range is an input, whatever the metric's own
	// column holds (a day with samples and no stored percentile is still a day of the chart).
	allRows bool
	// ownersAsOf is set by withRepositoryOwners, never by the registry: the instant the team of a stored row of a
	// repository-owned table is read at (the owner of its repository).
	ownersAsOf *time.Time
}

type metricRegistryArtifact struct {
	SchemaVersion int                `json:"schema_version"`
	Metrics       []metricDefinition `json:"metrics"`
}

//go:embed metric_registry.json
var metricRegistryJSON []byte

var supportedMetrics = mustLoadMetricRegistry()

func mustLoadMetricRegistry() map[string]metricDefinition {
	var artifact metricRegistryArtifact
	if err := json.Unmarshal(metricRegistryJSON, &artifact); err != nil || artifact.SchemaVersion != 1 {
		panic("invalid embedded report metric registry")
	}
	result := make(map[string]metricDefinition, len(artifact.Metrics))
	for _, definition := range artifact.Metrics {
		definition = applyGoDeclarations(definition)
		if definition.CanonicalName == "" || definition.DisplayName == "" ||
			definition.Unit == "" || !identifier.MatchString(definition.CanonicalName) ||
			!identifier.MatchString(definition.SourceTable) {
			panic("invalid embedded report metric definition")
		}
		if _, exists := result[definition.CanonicalName]; exists {
			panic("duplicate embedded report metric definition")
		}
		result[definition.CanonicalName] = definition
	}
	return result
}

// The registry artifact mirrors the Python registry and cannot be edited from
// Go, so what the Go reader knows about the real schema is declared here, once,
// and applied to each entry at load (applyGoDeclarations).
//
// registryTableToSchemaTable maps a source table the registry names to the
// table the migrations create. The registry names one table that the Go writers
// retired: the rule classifier's investment_metrics_daily is no longer written
// (CHAOS-9264), and its counts are read from work_item_completion_daily. The two
// Python names no migration built (ic_landscape_rolling, work_item_state_duration_daily)
// stay as read aliases of an older registry artifact; the current artifact names the
// migrated tables. The registry's
// investment_area and project_stream entries stay text and are refused as
// charts; churn_loc is read from the new table (NULL there when no sized pull request is linked, CHAOS-9920).
var registryTableToSchemaTable = map[string]string{
	"investment_metrics_daily":       "work_item_completion_daily",
	"ic_landscape_rolling":           "ic_landscape_rolling_30d",
	"work_item_state_duration_daily": "work_item_state_durations_daily",
}

// nonNumericMetrics names the registry entries whose column is not a number:
// a dimension or an attribute of the row (text), or a point in time
// (timestamp). A chart of one is refused with a ChartMetricError; every other
// registry metric is numeric. The test
// TestClickHouseQueryAdapterChartsEveryRegistryMetric holds this set equal to
// the column types of the migrated schema.
var nonNumericMetrics = map[string]string{
	"assignee": "text", "author": "text", "reviewer": "text", "commit_hash": "text",
	"size_bucket": "text", "work_item_id": "text", "investment_area": "text",
	"project_stream": "text", "issue_type_norm": "text", "map_name": "text",
	"created_at": "timestamp", "started_at": "timestamp", "completed_at": "timestamp",
}

// retiredClassifierMetrics are the registry entries that name a column the rule classifier stored and no table
// holds any more (CHAOS-9264): they stay in the registry artifact, which mirrors the Python registry, and a chart of
// one is refused as text like any dimension attribute.
var retiredClassifierMetrics = map[string]bool{"investment_area": true, "project_stream": true}

const (
	valueKindNumeric    = "numeric"
	kindUndeclaredTable = "undeclared-table"
)

func applyGoDeclarations(definition metricDefinition) metricDefinition {
	if table, ok := registryTableToSchemaTable[definition.SourceTable]; ok {
		slog.Debug("report metric registry source table aliased to the migrated table",
			"metric", definition.CanonicalName, "registry_table", definition.SourceTable, "table", table)
		definition.SourceTable = table
	}
	definition.ValueKind = valueKindNumeric
	if kind, ok := nonNumericMetrics[definition.CanonicalName]; ok {
		definition.ValueKind = kind
	}
	return definition
}

// ChartMetricError is the refusal of a chart of a metric the reader cannot
// chart. It is a request error (it matches ErrContractMismatch), not a
// dependency outage: retrying the same plan cannot change the answer.
type ChartMetricError struct {
	Metric string
	// Kind is the value kind of a non-numeric metric ("text", "timestamp"), or
	// "undeclared-table" for a metric whose source table has no tableReads entry.
	Kind  string
	Table string
}

func (err *ChartMetricError) Error() string {
	if err.Kind == kindUndeclaredTable {
		return fmt.Sprintf("report chart metric %q reads table %q, which has no read declaration: it cannot be charted", err.Metric, err.Table)
	}
	return fmt.Sprintf("report chart metric %q is %s, not a number: it cannot be charted", err.Metric, err.Kind)
}

// Is makes the refusal an invalid-request error.
func (err *ChartMetricError) Is(target error) bool { return target == ErrContractMismatch }

// validateChartMetrics refuses every non-numeric chart of the plan before any
// query runs, and logs the refusal with the metric name.
func validateChartMetrics(ctx context.Context, charts []ChartSpec) error {
	for _, spec := range charts {
		definition, ok := supportedMetrics[spec.Metric]
		if !ok {
			continue
		}
		definition = withChartRule(definition)
		kind := definition.ValueKind
		if _, declared := tableReads[definition.SourceTable]; !declared {
			kind = kindUndeclaredTable
		}
		if kind == valueKindNumeric {
			continue
		}
		err := &ChartMetricError{Metric: spec.Metric, Kind: kind, Table: definition.SourceTable}
		slog.ErrorContext(ctx, "report.chart_metric_refused",
			"metric", spec.Metric, "value_kind", kind, "source_table", definition.SourceTable,
			"chart_id", spec.ChartID, "error", err)
		return err
	}
	return nil
}

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func (adapter *ClickHouseQueryAdapter) executeChart(ctx context.Context, spec ChartSpec) (ChartResult, error) {
	definition, ok := supportedMetrics[spec.Metric]
	if !ok || !identifier.MatchString(spec.Metric) || !identifier.MatchString(definition.SourceTable) {
		return ChartResult{}, fmt.Errorf("unsupported chart metric %q", spec.Metric)
	}
	definition = chartDefinition(spec, definition, adapter.asOf())
	result := ChartResult{
		Spec: spec, Title: spec.Title, SourceTable: definition.SourceTable, Unit: definition.Unit,
	}
	if result.Title == "" {
		result.Title = definition.DisplayName
	}
	if rule, ok := teamWorkItemRuleOf(spec, definition); ok {
		if rule.whole {
			result.NotApplicable = rule.reason
			return result, nil
		}
		result.Note = rule.reason
	}
	statement, parameters, err := buildChartQuery(spec, definition)
	if err != nil {
		return ChartResult{}, err
	}
	rows, err := adapter.conn.Query(ctx, statement, parameters...)
	if err != nil {
		logChartFailure(ctx, spec, definition, "query", err)
		return ChartResult{}, fmt.Errorf("query report chart: %w", ErrDependencyUnavailable)
	}
	defer rows.Close()
	for rows.Next() {
		var group *string
		var y *float64
		var x string
		temporal := spec.GroupBy == "day" || spec.GroupBy == "week" || spec.GroupBy == "month" ||
			(spec.GroupBy == "" && (spec.ChartType == "line" || spec.ChartType == "heatmap"))
		if temporal {
			var instant time.Time
			if err := rows.Scan(&instant, &group, &y); err != nil {
				logChartFailure(ctx, spec, definition, "scan", err)
				return ChartResult{}, fmt.Errorf("scan report chart: %w", ErrDependencyUnavailable)
			}
			x = instant.Format(time.DateOnly)
		} else {
			var xValue *string
			if err := rows.Scan(&xValue, &group, &y); err != nil {
				logChartFailure(ctx, spec, definition, "scan", err)
				return ChartResult{}, fmt.Errorf("scan report chart: %w", ErrDependencyUnavailable)
			}
			if xValue != nil {
				x = *xValue
			}
		}
		if y == nil {
			continue
		}
		point := DataPoint{X: x, Y: *y}
		if group != nil {
			point.Group = *group
		}
		result.DataPoints = append(result.DataPoints, point)
	}
	if err := rows.Err(); err != nil {
		logChartFailure(ctx, spec, definition, "iterate", err)
		return ChartResult{}, fmt.Errorf("iterate report chart: %w", ErrDependencyUnavailable)
	}
	if err := adapter.addReportCompletenessNote(ctx, spec, definition, &result); err != nil {
		return ChartResult{}, err
	}
	// CHAOS-4140: best-effort telemetry for the dedup guard buildChartQuery
	// just applied (or, for a source with no re-drive risk, did not need
	// to). A telemetry fault here must never fail a chart that itself
	// rendered successfully -- same philosophy as ObserveDORAPartition's
	// callers ignoring its error.
	adapter.observeDedupGuard(ctx, spec, definition)
	return result, nil
}

// chartDefinition is the definition a chart of the registry definition is built from: its rule, its pooled source, and
// the owners instant of a repository-owned table. asOf is the instant the team owners are read at.
func chartDefinition(spec ChartSpec, definition metricDefinition, asOf time.Time) metricDefinition {
	return withRepositoryOwners(withPooledChart(withChartRule(definition), asOf), asOf)
}

// logChartFailure records the real cause of a failed chart read. The error
// returned to the caller stays the bounded ErrDependencyUnavailable (the cause
// of a driver error is not for a report run's stored status); without this
// line the cause was dropped and a refused scan looked like an outage. The
// whole report fails with the chart: a failed read never becomes a measured 0.
// The job runtime counts the failed run by its reason.
func logChartFailure(ctx context.Context, spec ChartSpec, definition metricDefinition, stage string, cause error) {
	slog.ErrorContext(ctx, "report.chart_read_failed",
		"stage", stage, "metric", spec.Metric, "source_table", definition.SourceTable,
		"chart_id", spec.ChartID, "chart_type", spec.ChartType, "group_by", spec.GroupBy, "error", cause)
}

// buildChartWhere builds the WHERE clause and bound parameters shared by
// buildChartQuery's chart aggregate and observeDedupGuard's companion count
// query (CHAOS-4140) -- both must scan exactly the same key range, or the
// dedup-guard counters would not describe the chart they are attached to.
func buildChartWhere(spec ChartSpec, definition metricDefinition) (string, []any, error) {
	clauses := []string{spec.Metric + " IS NOT NULL"}
	if definition.rule != "" || definition.allRows {
		// A rule has no column of the metric's name. Every stored row is an
		// input of the rule; the rule itself says when a bucket has no value.
		clauses = []string{"1"}
	}
	parameters := make([]any, 0, 5)
	if spec.OrganizationID != "" {
		clauses = append(clauses, "org_id = {org_id:String}")
		parameters = append(parameters, clickhouse.Named("org_id", spec.OrganizationID))
	}
	if spec.TimeRangeStart != "" {
		if _, err := time.Parse(time.DateOnly, spec.TimeRangeStart); err != nil {
			return "", nil, ErrContractMismatch
		}
		clauses = append(clauses, definition.dayColumn()+" >= {time_range_start:Date}")
		parameters = append(parameters, clickhouse.Named("time_range_start", spec.TimeRangeStart))
	}
	if spec.TimeRangeEnd != "" {
		if _, err := time.Parse(time.DateOnly, spec.TimeRangeEnd); err != nil {
			return "", nil, ErrContractMismatch
		}
		clauses = append(clauses, definition.dayColumn()+" <= {time_range_end:Date}")
		parameters = append(parameters, clickhouse.Named("time_range_end", spec.TimeRangeEnd))
	}
	switch {
	case len(spec.FilterTeams) == 0 || !definition.hasDimension("team"):
	case definition.ownersAsOf == nil:
		if !teamSetChart(spec, definition) {
			clauses = append(clauses, "team_id IN {filter_teams:Array(String)}")
		}
		parameters = append(parameters, clickhouse.Named("filter_teams", spec.FilterTeams))
	case spec.GroupBy != "team":
		// A team group filters its owner join instead (buildChartQuery): the same bindings twice would collide.
		condition, bindings := teamscope.RepoCondition(spec.OrganizationID, "toString(repo_id)", spec.FilterTeams, *definition.ownersAsOf)
		named, err := pooledNamedArguments(bindings)
		if err != nil {
			return "", nil, err
		}
		clauses = append(clauses, condition)
		parameters = append(parameters, named...)
	}
	if len(spec.FilterRepos) > 0 && definition.hasDimension("repo") {
		clauses = append(clauses, "toString(repo_id) IN {filter_repos:Array(String)}")
		parameters = append(parameters, clickhouse.Named("filter_repos", spec.FilterRepos))
	}
	return strings.Join(clauses, " AND\n        "), parameters, nil
}

// dedupGuardQuery returns a companion COUNT query for a chart metric whose
// source table is declared in tableReads (CHAOS-4140's dedup
// guard applies to every charted table), or ok=false for an undeclared table. It scans the SAME where clause and bound parameters
// buildChartQuery's aggregate applies, so "observed" is exactly the physical
// row count behind that chart's key range; uniqExact over the table's own
// natural key gives the deduped row count dedupFromSource's LIMIT 1 BY would
// collapse to, so observed-minus-that is the retried-generation rows the
// guard discarded.
func dedupGuardQuery(spec ChartSpec, definition metricDefinition) (statement string, parameters []any, table string, ok bool) {
	if definition.pooled != nil {
		// A pooled chart reads the raw runs (FINAL), not the daily table's retried generations.
		return "", nil, "", false
	}
	read, ok := tableReads[definition.SourceTable]
	if !ok {
		return "", nil, "", false
	}
	keys := read.Key
	where, parameters, err := buildChartWhere(spec, definition)
	if err != nil {
		return "", nil, "", false
	}
	statement = fmt.Sprintf(`SELECT
        count() AS observed,
        uniqExact(%s) AS distinct_keys
    FROM %s
    WHERE
        %s`, strings.Join(keys, ", "), definition.SourceTable, where)
	return statement, parameters, definition.SourceTable, true
}

// observeDedupGuard runs dedupGuardQuery and reports it to the wired
// observer, best-effort. adapter.dedupObserver is nil unless
// SetDedupObserver was called (production wiring only, see
// NewProductionRuntimeAdapters), so this is a no-op for every existing test
// construction of ClickHouseQueryAdapter and adds no query when unwired.
func (adapter *ClickHouseQueryAdapter) observeDedupGuard(ctx context.Context, spec ChartSpec, definition metricDefinition) {
	if adapter == nil || adapter.dedupObserver == nil {
		return
	}
	if wholePersonLandscapeMetric(spec, definition) {
		// The chart reads the landscape's points (with no repository filter:
		// a point has no repository) and the person's user rows.
		pointSpec := spec
		pointSpec.FilterRepos = nil
		if statement, parameters, table, ok := dedupGuardQuery(pointSpec, definition); ok {
			adapter.observeDedupStatement(ctx, statement, parameters, table)
		}
		statement, parameters := wholePersonUserRowsGuardQuery(spec)
		adapter.observeDedupStatement(ctx, statement, parameters, "user_metrics_daily")
		return
	}
	statement, parameters, table, ok := dedupGuardQuery(spec, definition)
	if !ok {
		return
	}
	adapter.observeDedupStatement(ctx, statement, parameters, table)
}

func (adapter *ClickHouseQueryAdapter) observeDedupStatement(ctx context.Context, statement string, parameters []any, table string) {
	row := adapter.conn.QueryRow(ctx, statement, parameters...)
	var observed, distinctKeys uint64
	if err := row.Scan(&observed, &distinctKeys); err != nil {
		slog.Default().DebugContext(ctx, "report.dedup_guard_read_failed", "table", table, "error", err)
		return
	}
	if distinctKeys > observed {
		return
	}
	skipped := observed - distinctKeys
	_ = adapter.dedupObserver.ObserveReportDedupGuard(
		table, jobruntime.ReportDedupReasonRetryGeneration, int(observed), int(skipped),
	)
}

// wholePersonUserRowsGuardQuery is the dedup guard of the user rows a
// whole-person landscape chart reads: the organization's user_metrics_daily
// rows of the 29 days before the chart's first day through its last day, of
// the chart's repositories when it has a repository filter.
func wholePersonUserRowsGuardQuery(spec ChartSpec) (string, []any) {
	const table = "user_metrics_daily"
	read := tableReads[table]
	clauses := []string{"1"}
	var parameters []any
	if spec.OrganizationID != "" {
		clauses = append(clauses, "org_id = {org_id:String}")
		parameters = append(parameters, clickhouse.Named("org_id", spec.OrganizationID))
	}
	if spec.TimeRangeStart != "" {
		clauses = append(clauses, "day >= {time_range_start:Date} - 29")
		parameters = append(parameters, clickhouse.Named("time_range_start", spec.TimeRangeStart))
	}
	if spec.TimeRangeEnd != "" {
		clauses = append(clauses, "day <= {time_range_end:Date}")
		parameters = append(parameters, clickhouse.Named("time_range_end", spec.TimeRangeEnd))
	}
	if len(spec.FilterRepos) > 0 {
		clauses = append(clauses, "toString(repo_id) IN {filter_repos:Array(String)}")
		parameters = append(parameters, clickhouse.Named("filter_repos", spec.FilterRepos))
	}
	return fmt.Sprintf(`SELECT
        count() AS observed,
        uniqExact(%s) AS distinct_keys
    FROM %s
    WHERE
        %s`, strings.Join(read.Key, ", "), table, strings.Join(clauses, " AND ")), parameters
}

func buildChartQuery(spec ChartSpec, definition metricDefinition) (string, []any, error) {
	if _, declared := tableReads[definition.SourceTable]; !declared {
		return "", nil, &ChartMetricError{Metric: spec.Metric, Kind: kindUndeclaredTable, Table: definition.SourceTable}
	}
	if definition.pooled != nil {
		return buildPooledChartQuery(spec, definition)
	}
	xExpression, xType, temporal := "'total'", "String", false
	day := definition.dayColumn()
	switch spec.GroupBy {
	case "day":
		xExpression, xType, temporal = "toDate("+day+")", "Date", true
	case "week":
		xExpression, xType, temporal = "toStartOfWeek("+day+")", "Date", true
	case "month":
		xExpression, xType, temporal = "toStartOfMonth("+day+")", "Date", true
	case "team", "repo", "service":
		switch {
		case !definition.hasDimension(spec.GroupBy):
			xExpression = "'unscoped'"
		case spec.GroupBy == "team" && definition.ownersAsOf != nil:
			xExpression = "own.owner_team_id"
		default:
			xExpression = spec.GroupBy + "_id"
		}
	}
	if spec.GroupBy == "" && (spec.ChartType == "line" || spec.ChartType == "heatmap") &&
		definition.hasDimension("day") {
		xExpression, xType, temporal = "toDate("+day+")", "Date", true
	}
	yExpression := fmt.Sprintf("avg(%s)", spec.Metric)
	if definition.ownersAsOf != nil {
		// avg() of no row is NaN, which a total (no GROUP BY) would draw as a point; a team that owns no repository and
		// a window with no row have no value. The mean keys of user_metrics_daily reach this.
		yExpression = fmt.Sprintf("avgOrNull(%s)", spec.Metric)
	}
	if strings.HasSuffix(spec.Metric, "_count") || definition.Unit == "count" {
		// sum() of an unsigned integer column is UInt64 in ClickHouse and the
		// chart read scans y into a float64, which the driver refuses. Cast
		// in the query so the scan target never depends on the column type.
		yExpression = fmt.Sprintf("toFloat64(sum(%s))", spec.Metric)
	}
	if definition.rule != "" {
		yExpression = definition.rule
	}
	// yExpression for a numerator/denominator ratio metric stays a plain
	// avg(metric) -- CHAOS-4329 codex round 2 ("preserve team-level
	// averaging"): the recompute happens one layer down, in the FROM
	// source built below, which pre-collapses to (org_id, team_id, day)
	// BEFORE this aggregate ever runs. Recomputing SUM(numerator)/
	// SUM(denominator) at THIS layer would sum across every team in
	// scope, not just a team's own repos, silently changing an org-wide
	// chart's existing equal-weighted "avg across teams" semantics into a
	// commit-weighted ratio across the whole org.
	source, where, parameters, err := chartSource(spec, definition)
	if err != nil {
		return "", nil, err
	}
	if spec.GroupBy == "" && (spec.ChartType == "scorecard" || spec.ChartType == "trend_delta" || spec.ChartType == "table") {
		return fmt.Sprintf(`SELECT
        CAST('total', '%s') AS x,
        CAST(NULL, 'Nullable(String)') AS group_value,
        %s AS y
    FROM %s
    WHERE
        %s`, xType, yExpression, source, where), parameters, nil
	}
	order := "y DESC, x"
	if temporal {
		order = "x"
	}
	return fmt.Sprintf(`SELECT
        %s AS x,
        CAST(NULL, 'Nullable(String)') AS group_value,
        %s AS y
    FROM %s
    WHERE
        %s
    GROUP BY x
    ORDER BY %s`, xExpression, yExpression, source, where, order), parameters, nil
}

// chartSource returns the FROM source, the WHERE clause and the bound parameters of a non-pooled chart: the rows the
// chart aggregates. A companion read of the same rows (reportCompletenessQuery) takes them from here.
func chartSource(spec ChartSpec, definition metricDefinition) (string, string, []any, error) {
	where, parameters, err := buildChartWhere(spec, definition)
	if err != nil {
		return "", "", nil, err
	}
	// CHAOS-4246: dedupFromSource wraps a re-run-affected table in its
	// latest-generation source (see dedup.go) so a re-drive is never summed
	// alongside its earlier generation. A table with no known re-drive risk
	// passes through unchanged.
	source := sourceFrom(spec.Metric, definition)
	if teamChart(spec, definition) {
		source = teamDedupFromSource(definition.SourceTable)
	}
	if teamSetChart(spec, definition) {
		source = teamSetDedupFromSource(spec, definition)
	}
	if wholePersonLandscapeMetric(spec, definition) {
		// A landscape point holds no repository (its repo_id is a constant
		// placeholder), so a repository filter selects the person's user rows
		// of those repositories, not points.
		pointSpec := spec
		pointSpec.FilterRepos = nil
		pointWhere, pointParameters, err := buildChartWhere(pointSpec, definition)
		if err != nil {
			return "", "", nil, err
		}
		repoFilter := ""
		if len(spec.FilterRepos) > 0 {
			repoFilter = " AND toString(person_rows.repo_id) IN {filter_repos:Array(String)}"
			pointParameters = append(pointParameters, clickhouse.Named("filter_repos", spec.FilterRepos))
		}
		source = wholePersonLandscapeSource(spec.Metric, source, pointWhere, repoFilter)
		where, parameters = "1", pointParameters
	}
	if spec.GroupBy == "team" && definition.ownersAsOf != nil {
		ownerJoin, named, err := repositoryOwnerJoin(spec.OrganizationID, spec.FilterTeams, *definition.ownersAsOf)
		if err != nil {
			return "", "", nil, err
		}
		source += ownerJoin
		parameters = append(parameters, named...)
	}
	return source, where, parameters, nil
}

// wholePersonLandscapeColumns maps each person metric of ic_landscape_rolling_30d
// to its whole-person value over the 30-day window (ruling D5986). The landscape
// stores a person's numbers per OWNING team (CHAOS-9395): the person's work in
// that team's repositories, a different number in each team. A chart that is
// not grouped by team counts each person once with the person's WHOLE value,
// read from user_metrics_daily -- never rebuilt from the team rows (a shared
// repository is in two teams, and a median or a max does not add). x_raw is
// the map's x axis of icfinalize.LandscapeAxes, y_raw its delivery axis.
//
// The normalized coordinates (x_norm, y_norm) are not here: they are ranks
// inside one team, and a chart of them keeps one value per (person, team).
//
// The whole cycle reads the days that hold a cycle only, as the landscape
// compute does (icfinalize rollingStatsGitArmSQL): a day with no merged pull
// request has no cycle, and a person with no such day has no whole cycle
// (NULL), which the chart's mean leaves out.
var wholePersonLandscapeColumns = map[string]string{
	"churn_loc_30d":       "whole_churn",
	"delivery_units_30d":  "whole_delivery",
	"cycle_p50_30d_hours": "whole_cycle",
	"wip_max_30d":         "whole_wip",
	"x_raw": "multiIf(map_name = 'churn_throughput', log1p(whole_churn), " +
		"map_name = 'cycle_throughput', log1p(whole_cycle), whole_wip)",
	"y_raw": "whole_delivery",
}

// wholePersonLandscapeMetric says whether the chart reads whole-person values:
// a landscape person metric in a chart not grouped by team.
func wholePersonLandscapeMetric(spec ChartSpec, definition metricDefinition) bool {
	if spec.GroupBy == "team" || definition.SourceTable != "ic_landscape_rolling_30d" {
		return false
	}
	_, ok := wholePersonLandscapeColumns[spec.Metric]
	return ok
}

// wholePersonLandscapeSource is the FROM source of a whole-person chart. The
// chart's own filter (organization, days, teams) runs on the landscape's live
// points and says WHICH people of which day and map are in the chart; a
// repository filter (repoFilter) selects the person's user rows of those
// repositories; one row per (organization, repository, map, day, person) then carries
// the person's whole value: the person's live user_metrics_daily rows of the
// 30 days ending on that day, as the landscape compute reads them.
func wholePersonLandscapeSource(metric, landscapeSource, where, repoFilter string) string {
	return fmt.Sprintf(`(
        SELECT org_id, repo_id, map_name, as_of_day, identity_id, %s AS %s
        FROM (
            SELECT
                points.org_id AS org_id, points.repo_id AS repo_id, points.map_name AS map_name,
                points.as_of_day AS as_of_day, points.identity_id AS identity_id,
                toFloat64(sum(person_rows.loc_touched)) AS whole_churn,
                toFloat64(sum(person_rows.delivery_units)) AS whole_delivery,
                median(if(toInt64(person_rows.delivery_units) - toInt64(person_rows.work_items_completed) > 0,
                    CAST(person_rows.cycle_p50_hours, 'Nullable(Float64)'), NULL)) AS whole_cycle,
                toFloat64(max(person_rows.work_items_active)) AS whole_wip
            FROM (
                SELECT DISTINCT org_id, repo_id, map_name, as_of_day, identity_id
                FROM %s
                WHERE
                %s
            ) AS points
            INNER JOIN (SELECT * FROM %s) AS person_rows
                ON person_rows.org_id = points.org_id AND person_rows.identity_id = points.identity_id
            WHERE person_rows.day >= points.as_of_day - 29 AND person_rows.day <= points.as_of_day%s
            GROUP BY org_id, repo_id, map_name, as_of_day, identity_id
        )
    ) AS ic_landscape_rolling_30d`, wholePersonLandscapeColumns[metric], metric, landscapeSource, where,
		dedupFromSource("user_metrics_daily"), repoFilter)
}

// sourceFrom is the FROM source for buildChartQuery's outer SELECT.
//
// For an ordinary metric this is just the table's dedup source (latest
// generation per natural key -- dedupFromSource). For a metric declaring a
// numerator/denominator pair (CHAOS-4329, table-local -- see
// metricDefinition.Numerator's doc comment), it is a nested subquery that
// FIRST collapses to one row per (org_id, team_id, day), summing the
// additive numerator/denominator across a team's repos and recomputing the
// ratio -- exactly the SUM-then-recompute pattern the 4 named
// team_metrics_daily readers use (Python mirror:
// reports/charts.py::_source_from). The outer query then applies its
// EXISTING avg()/GROUP BY x logic on top of this already-team-collapsed
// view, so a team's repos are summed together but teams are never summed
// into each other: an org-wide chart (no team filter) still averages EACH
// team's own ratio, unchanged from before this table had a repo_id column.
// sourceFrom mirrors Python's _source_from (reports/charts.py). For a
// numerator/denominator metric (CHAOS-4329, table-local) it also drops the
// legacy empty-string repo_id bucket for any (team_id, day) key that also
// has real per-repo rows -- the same legacy-bucket-suppression every other
// team_metrics_daily reader applies (codex round 3, P1). Without this, a
// historical day re-driven with real per-repo rows after migration 080
// would sum the old pre-migration aggregate together with the new per-repo
// rows and double-count that day.
//
// The window's PARTITION BY includes org_id (unlike the 4 named readers'
// equivalent window, which can omit it because THEY embed a
// "WHERE org_id = ..." filter inside their own innermost subquery, before
// their window runs). This function has no such caller-scoped filter
// available -- buildChartQuery's org_id/day-range/team WHERE clause is
// applied in the OUTER query, after this subquery's own GROUP BY has
// already collapsed rows. Without org_id in the PARTITION BY, a
// legacy-only day for one org would incorrectly read another org's
// unrelated real per-repo rows sharing the same (day, team_id) and see a
// nonzero real_repo_count, wrongly dropping its own legacy row and
// returning no data for that org's untouched historical day
// (independent-review coverage gap, verified as a real defect once a
// legacy-only-day test was added).
func sourceFrom(metric string, definition metricDefinition) string {
	dedupSource := dedupFromSource(definition.SourceTable)
	if definition.Numerator == "" || definition.Denominator == "" {
		return dedupSource
	}
	return fmt.Sprintf(`(
        SELECT
            org_id,
            team_id,
            day,
            if(sum(%s) > 0,
               sum(%s) / sum(%s), 0.0
            ) AS %s
        FROM (
            SELECT
                *,
                countIf(repo_id != '') OVER (PARTITION BY org_id, day, team_id) AS real_repo_count
            FROM %s
        )
        WHERE repo_id != '' OR real_repo_count = 0
        GROUP BY org_id, team_id, day
    ) AS %s`,
		definition.Denominator, definition.Numerator, definition.Denominator,
		metric, dedupSource, definition.SourceTable)
}

// teamChart reports whether a chart reads the team view (CHAOS-14353): a chart
// filtered to exactly ONE team, or grouped by team (CHAOS-14772: each point is the
// chart of that team alone), of a table that holds team rows, whose team filter
// is the stored team_id (no owner join), for one organization, of a metric read
// straight from the table. A chart of several teams WITHOUT a group by team sums a
// team set and reads the team-set view (teamSetChart, CHAOS-14800). The filter is a set of
// distinct ids (decodeReportDefinition, distinctTeamIDs), so a filter that
// repeats one id asks for one team.
func teamChart(spec ChartSpec, definition metricDefinition) bool {
	return (len(spec.FilterTeams) == 1 || spec.GroupBy == "team") && spec.OrganizationID != "" &&
		rowview.HasTeamRows(definition.SourceTable) && definition.hasDimension("team") &&
		definition.ownersAsOf == nil && definition.pooled == nil &&
		definition.Numerator == "" && definition.Denominator == ""
}

// teamSetChart reports whether a chart reads the team-set view (CHAOS-14800): a chart filtered to SEVERAL teams, not
// grouped by team, under the conditions of teamChart.
func teamSetChart(spec ChartSpec, definition metricDefinition) bool {
	return len(spec.FilterTeams) > 1 && spec.GroupBy != "team" && spec.OrganizationID != "" &&
		rowview.HasTeamRows(definition.SourceTable) && definition.hasDimension("team") &&
		definition.ownersAsOf == nil && definition.pooled == nil &&
		definition.Numerator == "" && definition.Denominator == ""
}

// dayColumn is the Date column of the metric's source table that time ranges
// and day/week/month buckets apply to.
func (definition metricDefinition) dayColumn() string {
	if read, ok := tableReads[definition.SourceTable]; ok && read.Day != "" {
		return read.Day
	}
	return "day"
}

func (definition metricDefinition) hasDimension(target string) bool {
	for _, dimension := range definition.Dimensions {
		if dimension == target {
			return true
		}
	}
	return false
}
