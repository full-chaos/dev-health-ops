// Package teamkeytables declares the daily tables whose sorting key holds a
// team id and that take the stale-key rule, and builds from one declaration
// the two things that must agree:
//
//   - what the WRITER reads and stores: the live keys of a day and the row of
//     zeros that supersedes a key (package daily, stale_team_keys.go);
//   - what a READER must leave out: a key whose newest row is a row of zeros
//     holds no measure. A reader that sums is right with such a row. A reader
//     that takes an average over rows, or counts rows, would take the row of
//     zeros as a sample of 0; it adds LiveRow (or LiveHaving) to its read.
//
// The package holds declarations and SQL text only. It imports no store and
// no job package, so the query packages can use it.
package teamkeytables

import (
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// ErrInvalid means a declaration or a key value is not usable.
var ErrInvalid = errors.New("teamkeytables: invalid declaration or key value")

// KeyKind is how one key column is read and stored.
type KeyKind int

const (
	// KeyString is a String, LowCardinality(String) or Enum column.
	KeyString KeyKind = iota
	// KeyNullableString is a Nullable(String) column that the sorting key
	// holds as ifNull(column, ''): the empty value is stored as NULL.
	KeyNullableString
	// KeyUUID is a UUID column.
	KeyUUID
	// KeyNullableUUID is a Nullable(UUID) column that the sorting key holds as
	// ifNull(column, the nil id): the nil id is stored as NULL.
	KeyNullableUUID
)

// KeyColumn is one column of a table's sorting key.
type KeyColumn struct {
	Name string
	Kind KeyKind
}

// Table declares one team-keyed daily table for the stale-key rule.
type Table struct {
	// Table is the ClickHouse table.
	Table string
	// Family is the families.json name of the daily family that writes it.
	Family string
	// DayColumn is the Date column of the sorting key.
	DayColumn string
	// Keys are the sorting-key columns other than org_id and DayColumn, in the
	// order of the key.
	Keys []KeyColumn
	// TeamColumn is the column that holds the team id: a key column, or, for a
	// table with Retracted set, a value column of a row (its sorting key holds
	// no team).
	TeamColumn string
	// Scope are the key columns that bound what one run computes. A run
	// supersedes only keys whose values of these columns are in its scope. An
	// empty Scope is a table that one run computes whole for the day.
	Scope []string
	// Retracted is the UInt8 column (DEFAULT 0) that marks a row of zeros, for a
	// table in which a MEASURED row can hold 0 in every measure, so a row of
	// zeros cannot be told from it by its measures (the two user-level tables,
	// CHAOS-9135, and the TestOps coverage table). A computed row stores 0, the row of zeros of the writer
	// stores 1, and a key is live while its NEWEST row holds 0. The marker is
	// read after the newest row of a key is chosen, never before: a retraction
	// newer than a value hides it, and a value newer than a retraction shows
	// it. A table with a Retracted column declares no measures to test.
	Retracted string
	// Carried are the value columns that the row of zeros of a table with a
	// Retracted column copies from the NEWEST row of its key (team_id and
	// team_name of the user-level tables, team_id and service_id of the TestOps
	// coverage table). A reader that filters on one of them
	// BEFORE it takes the newest row of a key then keeps the row of zeros next
	// to the row it retracts, and the newest of the two wins. Without the copy
	// that filter would drop the row of zeros and serve the older row.
	Carried []KeyColumn
	// Measures are the stored counts and values. A key is live while its
	// newest row holds a value other than 0 in one of them. Not used by a table
	// with a Retracted column.
	Measures []string
	// Counts are the measures that are unsigned integer columns: every
	// unsigned column of the table outside its sorting key. A row of zeros
	// holds 0 in each. See MarkerColumns.
	Counts []string
	// Marker is, for a table with no count column, the columns that are never
	// 0 in a row the family computed and are all 0 in a row of zeros. They are
	// measures of the declaration too. See MarkerColumns.
	Marker []string
	// NullableMeasures are the Nullable measures. A key is live while its
	// newest row holds a value in one of them.
	NullableMeasures []string
	// Labels are the stored columns that are a name of the key, not a
	// measure (team_name). A row of zeros stores the column default in them.
	Labels []string
	// Configuration are the stored columns that hold the configuration of the
	// compute, not a measure of the key. A row of zeros stores the column
	// default in them, and they do not make a key live.
	Configuration []string
	// Where is a fixed predicate for a table that the family shares with
	// another writer ("" for the whole table).
	Where string
}

// RowView is the last sorting-key column of the three aggregate work-item daily
// tables (migration 141, CHAOS-8863): the view a row counts in. The empty
// string is a legacy row (every view), 'org' counts each item once in the organization, 'scope'
// counts each item once in each work scope, 'team' counts each item once for
// each team that owns it (work_item_metrics_daily and
// work_item_state_durations_daily only). A key of the stale-key rule holds it as
// its last value.
var RowView = KeyColumn{"row_view", KeyString}

// The values of row_view. LegacyRowView is the empty string: the implicit
// default of the column, so a row of a writer that does not name it is legacy.
const (
	LegacyRowView = ""
	OrgRowView    = "org"
	ScopeRowView  = "scope"
	TeamRowView   = "team"
)

// TeamSetRowView is the row_view of the rows that count each item once under the set of the teams that own it
// (CHAOS-10665, work_item_metrics_daily and work_item_state_durations_daily only): their team_id is the sorted owning
// team ids joined by TeamSetSeparator, or the plain team id of an item of one team. It is a key string, not a team id.
const (
	TeamSetRowView   = "teamset"
	TeamSetSeparator = "\x1f"
)

// The team-keyed daily tables that take the shared rule. All lists them.
// TeamMetricsDailyPick is the whole version of one team_metrics_daily key: every
// measure of the table, so a pick that takes it by TeamMetricsDailyNewestOrder
// serves one version (its counts, its ratios and its liveness together).
const TeamMetricsDailyPick = `tuple(team_metrics_daily.commits_count, team_metrics_daily.after_hours_commits_count,
    team_metrics_daily.weekend_commits_count, team_metrics_daily.after_hours_commit_ratio,
    team_metrics_daily.weekend_commit_ratio)`

// TeamMetricsDailyNewestOrder is the version order of a team_metrics_daily key, the
// second argument of argMax(TeamMetricsDailyPick, ...): the newest computed_at, and on
// a tie the larger hash of the whole version. The served page (cognitiveload) and
// the recommendations job read the table by this one order, so a computed_at tie
// gives both the same version whatever the scan order.
const TeamMetricsDailyNewestOrder = `(team_metrics_daily.computed_at, cityHash64(` + TeamMetricsDailyPick + `))`

var (
	WorkItemMetricsDaily = Table{
		Table: "work_item_metrics_daily", Family: "work_item", DayColumn: "day",
		Keys:       []KeyColumn{{"provider", KeyString}, {"work_scope_id", KeyString}, {"team_id", KeyString}, RowView},
		TeamColumn: "team_id", Scope: []string{"provider", "work_scope_id"}, Labels: []string{"team_name"},
		Counts: []string{"items_started", "items_completed", "items_started_unassigned", "items_completed_unassigned", "wip_count_end_of_day", "wip_unassigned_end_of_day", "new_bugs_count", "new_items_count"},
		Measures: []string{
			"items_started", "items_completed", "items_started_unassigned", "items_completed_unassigned",
			"wip_count_end_of_day", "wip_unassigned_end_of_day", "bug_completed_ratio", "story_points_completed",
			"new_bugs_count", "new_items_count", "defect_intro_rate", "wip_congestion_ratio", "predictability_score",
		},
		NullableMeasures: []string{
			"cycle_time_p50_hours", "cycle_time_p90_hours", "lead_time_p50_hours", "lead_time_p90_hours",
			"wip_age_p50_hours", "wip_age_p90_hours",
		},
	}
	WorkItemStateDurationsDaily = Table{
		Table: "work_item_state_durations_daily", Family: "work_item_state", DayColumn: "day",
		Keys: []KeyColumn{
			{"provider", KeyString}, {"work_scope_id", KeyString}, {"team_id", KeyString}, {"status", KeyString}, RowView,
		},
		TeamColumn: "team_id", Scope: []string{"provider", "work_scope_id"}, Labels: []string{"team_name"},
		Counts:   []string{"items_touched"},
		Measures: []string{"duration_hours", "items_touched", "avg_wip"},
	}
	EstimateCoverageMetricsDaily = Table{
		Table: "estimate_coverage_metrics_daily", Family: "work_item_estimate", DayColumn: "day",
		Keys: []KeyColumn{
			{"provider", KeyString}, {"work_scope_id", KeyString}, {"team_id", KeyNullableString},
		},
		TeamColumn: "team_id", Scope: []string{"provider", "work_scope_id"}, Labels: []string{"team_name"},
		Counts:           []string{"estimated_count", "unestimated_count", "backlog_size"},
		Measures:         []string{"estimated_count", "unestimated_count", "backlog_size"},
		NullableMeasures: []string{"ratio"},
	}
	TeamMetricsDaily = Table{
		Table: "team_metrics_daily", Family: "team_wellbeing", DayColumn: "day",
		Keys:       []KeyColumn{{"team_id", KeyString}, {"repo_id", KeyString}},
		TeamColumn: "team_id", Scope: []string{"repo_id"}, Labels: []string{"team_name"},
		Counts: []string{"commits_count", "after_hours_commits_count", "weekend_commits_count"},
		Measures: []string{
			"commits_count", "after_hours_commits_count", "weekend_commits_count",
			"after_hours_commit_ratio", "weekend_commit_ratio",
		},
	}
	AIImpactMetricsDaily = Table{
		Table: "ai_impact_metrics_daily", Family: "ai_impact", DayColumn: "day",
		Keys: []KeyColumn{
			{"team_id", KeyString}, {"repo_id", KeyUUID}, {"work_type", KeyString}, {"attribution_bucket", KeyString},
		},
		TeamColumn: "team_id", Scope: []string{"repo_id"},
		Counts: []string{"prs_total", "prs_merged", "ai_assisted_prs", "agent_created_prs", "human_prs", "unknown_prs", "agent_created_pr_count", "rework_prs", "followup_commits_count", "revert_prs", "incidents_count", "test_gap_prs"},
		Measures: []string{
			"prs_total", "prs_merged", "ai_assisted_prs", "agent_created_prs", "human_prs", "unknown_prs",
			"agent_created_pr_count", "rework_prs", "followup_commits_count", "revert_prs", "incidents_count",
			"test_gap_prs", "leverage_prs_component",
		},
		NullableMeasures: []string{
			"ai_assisted_pr_ratio", "cycle_time_avg_hours", "baseline_cycle_time_avg_hours", "ai_cycle_time_delta_hours",
			"reviews_per_pr", "baseline_reviews_per_pr", "ai_review_amplification", "changes_requested_per_pr",
			"rework_drag_rate", "revert_rate", "incident_drag_rate", "test_gap_rate",
			"leverage_cycle_time_component", "leverage_review_component", "leverage_rework_component",
			"leverage_test_component", "leverage_incident_component",
		},
	}
	AIGovernanceCoverageDaily = Table{
		Table: "ai_governance_coverage_daily", Family: "ai_governance", DayColumn: "day",
		Keys:       []KeyColumn{{"team_id", KeyNullableString}, {"repo_id", KeyNullableUUID}},
		TeamColumn: "team_id",
		Counts:     []string{"ai_artifacts", "declared_artifacts", "human_reviewed_prs", "security_scanned_prs", "in_policy_artifacts"},
		Measures: []string{
			"ai_artifacts", "declared_artifacts", "human_reviewed_prs", "security_scanned_prs", "in_policy_artifacts",
		},
	}
	TeamCognitiveLoadDaily = Table{
		Table: "team_cognitive_load_daily", Family: "team_cognitive_load", DayColumn: "day",
		Keys:       []KeyColumn{{"team_id", KeyString}},
		TeamColumn: "team_id",
		Counts:     []string{"contributing_repo_count", "sample_author_count"},
		Measures: []string{
			"pr_interruption_load", "context_spread_count", "review_request_load",
			"contributing_repo_count", "sample_author_count",
		},
		NullableMeasures: []string{"after_hours_commit_ratio", "weekend_commit_ratio"},
	}
	// ic_landscape_rolling_30d holds one point for each (team, map, identity)
	// of a day. Its repo_id is one fixed placeholder id. cycle_p50_30d_hours is
	// NULL for a person with no 30-day cycle, and in a row of zeros (its
	// default).
	ICLandscapeRolling30d = Table{
		Table: "ic_landscape_rolling_30d", Family: "ic_finalize", DayColumn: "as_of_day",
		Keys: []KeyColumn{
			{"repo_id", KeyUUID}, {"team_id", KeyString}, {"map_name", KeyString}, {"identity_id", KeyString},
		},
		TeamColumn: "team_id",
		Counts:     []string{"churn_loc_30d", "delivery_units_30d", "wip_max_30d"},
		Measures: []string{
			"x_raw", "y_raw", "x_norm", "y_norm",
			"churn_loc_30d", "delivery_units_30d", "wip_max_30d",
		},
		NullableMeasures: []string{"cycle_p50_30d_hours"},
	}
	// compounding_risk_daily holds the team id in scope_id for the rows of
	// scope 'team'. The rows of scope 'repo' belong to another family and hold
	// no team id.
	//
	// The table has no count column, and a real row can hold NULL in every
	// score and input (a team with no input: severity unknown). So the
	// weights and thresholds of the compute are declared as measures: the
	// writer stores them in every real row and they are never 0, and a row of
	// zeros holds 0 in them. They are what tells a row of zeros from a real
	// row with no score.
	CompoundingRiskDailyTeam = Table{
		Table: "compounding_risk_daily", Family: "compounding_risk_team", DayColumn: "day",
		Keys:       []KeyColumn{{"scope", KeyString}, {"scope_id", KeyString}},
		TeamColumn: "scope_id",
		Measures: []string{
			"w_churn", "w_complexity", "w_ownership", "w_review", "threshold_elevated", "threshold_high",
		},
		Marker: []string{
			"w_churn", "w_complexity", "w_ownership", "w_review", "threshold_elevated", "threshold_high",
		},
		NullableMeasures: []string{
			"compounding_risk", "churn_norm", "complexity_norm", "ownership_norm", "review_norm",
			"rework_churn", "complexity_delta", "bus_factor", "ownership_gini", "single_owner_ratio",
			"review_latency_p90h", "merged_prs_30d", "reviewed_prs_30d", "review_share_30d",
		},
		// severity is the label of the score. A row of zeros stores its
		// default, 'unknown'.
		Configuration: []string{"severity"},
		Where:         "scope = 'team'",
	}
	// The two user-level tables hold the team of a person as a VALUE column:
	// their sorting key is (scope, person, day), so a recompute that gives the
	// person another team replaces the row, and the key that goes stale is a
	// (scope, person, day) that the compute no longer produces. A measured row
	// of these tables can hold 0 in every measure (a person assigned only to an
	// item created that day), so the row of zeros carries the Retracted marker.
	WorkItemUserMetricsDaily = Table{
		Table: "work_item_user_metrics_daily", Family: "work_item", DayColumn: "day",
		Keys: []KeyColumn{
			{"provider", KeyString}, {"work_scope_id", KeyString}, {"user_identity", KeyString}, RowView,
		},
		TeamColumn: "team_id", Scope: []string{"provider", "work_scope_id"}, Labels: []string{"team_name"},
		Retracted: "retracted", Carried: []KeyColumn{{"team_id", KeyString}, {"team_name", KeyString}},
	}
	UserMetricsDaily = Table{
		Table: "user_metrics_daily", Family: "repo_user_commit", DayColumn: "day",
		Keys:       []KeyColumn{{"repo_id", KeyUUID}, {"author_email", KeyString}},
		TeamColumn: "team_id", Scope: []string{"repo_id"}, Labels: []string{"team_name"},
		Retracted: "retracted", Carried: []KeyColumn{{"team_id", KeyNullableString}, {"team_name", KeyNullableString}},
	}
	// testops_test_metrics_daily holds one row for each (repository, day); the
	// team and the service of the repository are VALUE columns. A recompute of a
	// day that counts no kept suite any more (the newest attempt of its run moved
	// to a later day) produces no record, so the key that goes stale is the
	// (repository, day) itself. A stored row can hold 0 in every count (a day
	// stored by an older build whose cases were all of a moved run), so no
	// measure tells the row that retires the key from it: that row carries the
	// Retracted marker.
	TestopsTestMetricsDaily = Table{
		Table: "testops_test_metrics_daily", Family: "testops_test", DayColumn: "day",
		Keys:       []KeyColumn{{"repo_id", KeyUUID}},
		TeamColumn: "team_id", Scope: []string{"repo_id"},
		Retracted: "retracted", Carried: []KeyColumn{{"team_id", KeyNullableString}, {"service_id", KeyNullableString}},
	}
	// The three testops_risk tables hold one row for each (repository, day); the
	// team and the service of the repository are VALUE columns. A recompute of a
	// day that gives the family no record for a table (the day's only run moved
	// to another day, or no run of the day completed) writes no row, so the key
	// that goes stale is the (repository, day) itself. A measured row can hold 0
	// in every measure (a confidence of 0, a stability of 0), so the row that
	// retires the key carries the Retracted marker.
	TestopsReleaseConfidence = Table{
		Table: "testops_release_confidence", Family: "testops_risk", DayColumn: "day",
		Keys:       []KeyColumn{{"repo_id", KeyUUID}},
		TeamColumn: "team_id", Scope: []string{"repo_id"},
		Retracted: "retracted", Carried: []KeyColumn{{"team_id", KeyNullableString}, {"service_id", KeyNullableString}},
	}
	TestopsQualityDrag = Table{
		Table: "testops_quality_drag", Family: "testops_risk", DayColumn: "day",
		Keys:       []KeyColumn{{"repo_id", KeyUUID}},
		TeamColumn: "team_id", Scope: []string{"repo_id"},
		Retracted: "retracted", Carried: []KeyColumn{{"team_id", KeyNullableString}, {"service_id", KeyNullableString}},
	}
	TestopsPipelineStability = Table{
		Table: "testops_pipeline_stability", Family: "testops_risk", DayColumn: "day",
		Keys:       []KeyColumn{{"repo_id", KeyUUID}},
		TeamColumn: "team_id", Scope: []string{"repo_id"},
		Retracted: "retracted", Carried: []KeyColumn{{"team_id", KeyNullableString}, {"service_id", KeyNullableString}},
	}
	// testops_coverage_metrics_daily holds one row for each (repository, day); the
	// team and the service of the repository are VALUE columns. A recompute of a
	// day whose coverage record is gone (the run of the newest snapshot moved to
	// another day) produces no record, so the key that goes stale is the
	// (repository, day) itself. A stored row can hold NULL in every percentage,
	// so no measure tells the row that retires the key from it: that row carries
	// the Retracted marker.
	TestopsCoverageMetricsDaily = Table{
		Table: "testops_coverage_metrics_daily", Family: "testops_coverage", DayColumn: "day",
		Keys:       []KeyColumn{{"repo_id", KeyUUID}},
		TeamColumn: "team_id", Scope: []string{"repo_id"},
		Retracted: "retracted", Carried: []KeyColumn{{"team_id", KeyNullableString}, {"service_id", KeyNullableString}},
	}
	// testops_pipeline_metrics_daily holds one row for each (repository, day);
	// the team and the service of the repository are VALUE columns. A recompute
	// of a day that counts no run any more (the provider deleted the runs, or a
	// run moved to another day) produces no record, so the key that goes stale
	// is the (repository, day) itself. A stored row can hold 0 in every count
	// and NULL in every value, so no measure tells the row that retires the key
	// from it: that row carries the Retracted marker.
	TestopsPipelineMetricsDaily = Table{
		Table: "testops_pipeline_metrics_daily", Family: "testops_pipeline", DayColumn: "day",
		Keys:       []KeyColumn{{"repo_id", KeyUUID}},
		TeamColumn: "team_id", Scope: []string{"repo_id"},
		Retracted: "retracted", Carried: []KeyColumn{{"team_id", KeyNullableString}, {"service_id", KeyNullableString}},
	}
	// The three pooled delivery tables hold one row for each (repository, day)
	// and NO team column: a team is the owner of the repository at the read.
	// A recompute of a day that finds no sample any more (an expired incident
	// mapping, a cancelled deployment, a moved merge) produces no record, so the
	// key that goes stale is the (repository, day) itself. A stored row can
	// hold 0 in every count and NULL in every value, so the row that retires
	// the key carries the Retracted marker. TeamColumn is "": the census holds
	// these tables in its named list of team-less tables.
	IncidentMetricsDaily = Table{
		Table: "incident_metrics_daily", Family: "incident", DayColumn: "day",
		Keys: []KeyColumn{{"repo_id", KeyUUID}}, Scope: []string{"repo_id"}, Retracted: "retracted",
	}
	DeployMetricsDaily = Table{
		Table: "deploy_metrics_daily", Family: "deploy", DayColumn: "day",
		Keys: []KeyColumn{{"repo_id", KeyUUID}}, Scope: []string{"repo_id"}, Retracted: "retracted",
	}
	RepoMetricsDaily = Table{
		Table: "repo_metrics_daily", Family: "repo_user_commit", DayColumn: "day",
		Keys: []KeyColumn{{"repo_id", KeyUUID}}, Scope: []string{"repo_id"}, Retracted: "retracted",
	}
	TeamComplexityDaily = Table{
		Table: "team_complexity_daily", Family: "team_complexity", DayColumn: "day",
		Keys:       []KeyColumn{{"team_id", KeyString}},
		TeamColumn: "team_id",
		Counts:     []string{"loc_total", "cyclomatic_total", "high_complexity_functions", "very_high_complexity_functions", "contributing_repo_count"},
		Measures: []string{
			"loc_total", "cyclomatic_total", "cyclomatic_per_kloc", "high_complexity_functions",
			"very_high_complexity_functions", "contributing_repo_count",
		},
	}
)

// All is every table that takes the shared rule. The census of package daily
// (stale_team_keys_census_test.go) holds it against the schema baseline.
func All() []Table {
	return []Table{
		WorkItemMetricsDaily,
		WorkItemStateDurationsDaily,
		EstimateCoverageMetricsDaily,
		TeamMetricsDaily,
		AIImpactMetricsDaily,
		AIGovernanceCoverageDaily,
		TeamCognitiveLoadDaily,
		ICLandscapeRolling30d,
		CompoundingRiskDailyTeam,
		TeamComplexityDaily,
		WorkItemUserMetricsDaily,
		UserMetricsDaily,
		TestopsTestMetricsDaily,
		TestopsReleaseConfidence,
		TestopsQualityDrag,
		TestopsPipelineStability,
		TestopsCoverageMetricsDaily,
		TestopsPipelineMetricsDaily,
		IncidentMetricsDaily,
		DeployMetricsDaily,
		RepoMetricsDaily,
	}
}

// ByTable returns the declaration of a table. A reader that is built for more
// than one table asks here whether its table takes the rule.
func ByTable(name string) (Table, bool) {
	for _, table := range All() {
		if table.Table == name {
			return table, true
		}
	}
	return Table{}, false
}

// Valid reports whether the declaration is usable.
func (table Table) Valid() error {
	if table.Table == "" || table.DayColumn == "" || len(table.Keys) == 0 ||
		(table.Retracted == "" && len(table.Measures)+len(table.NullableMeasures) == 0) {
		return fmt.Errorf("%w: table %q is not declared", ErrInvalid, table.Table)
	}
	return nil
}

// ReadExpression is the text form of a key column in a read.
func (column KeyColumn) ReadExpression() string {
	switch column.Kind {
	case KeyNullableString:
		return "ifNull(" + column.Name + ", '')"
	case KeyNullableUUID:
		return "toString(ifNull(" + column.Name + ", toUUID('" + uuid.Nil.String() + "')))"
	default:
		return "toString(" + column.Name + ")"
	}
}

// StoredValue is the value that a row of zeros stores for a key column.
func (column KeyColumn) StoredValue(text string) (any, error) {
	switch column.Kind {
	case KeyNullableString:
		if text == "" {
			return (*string)(nil), nil
		}
		return &text, nil
	case KeyUUID:
		id, err := uuid.Parse(text)
		if err != nil {
			return nil, fmt.Errorf("%w: key column %s holds %q, not a uuid", ErrInvalid, column.Name, text)
		}
		return id, nil
	case KeyNullableUUID:
		id, err := uuid.Parse(text)
		if err != nil {
			return nil, fmt.Errorf("%w: key column %s holds %q, not a uuid", ErrInvalid, column.Name, text)
		}
		if id == uuid.Nil {
			return (*uuid.UUID)(nil), nil
		}
		return &id, nil
	default:
		return text, nil
	}
}

// MarkerColumns are the columns a reader can test to tell a row of zeros from
// a row the family computed, with no Float64 comparison. For a table with a
// Retracted column it is that column, which is 1 in a row of zeros and 0 in a
// computed row. For the other tables: the unsigned count
// columns of the table (all 0 in a row of zeros), or, for a table with no
// count column, its Marker columns (all 0 in a row of zeros, never 0 in a
// computed row). The writer stores 0 in every one of them: none is in the
// INSERT of a row of zeros and each has the column default 0.
//
// The test "every marker column is 0" is exact for the tables with a Marker
// and for the tables whose family always stores a count above 0. It is NOT
// exact for estimate_coverage_metrics_daily and for the 'unknown' bucket of
// ai_impact_metrics_daily, whose families store computed rows with every
// count 0, and for ic_landscape_rolling_30d, where a computed row can hold 0
// in its three counts (its x_norm and y_norm are never 0, see LiveRow).
func (table Table) MarkerColumns() []string {
	if table.Retracted != "" {
		return []string{table.Retracted}
	}
	if len(table.Counts) > 0 {
		return append([]string(nil), table.Counts...)
	}
	return append([]string(nil), table.Marker...)
}

// LiveHaving is the test of one key in a GROUP BY over the key columns of the
// raw table: the newest row of the key (by computed_at) holds a measure. It is
// false for a key whose newest row is a row of zeros.
//
// qualifier is the name or the alias of the table in the FROM clause with its
// dot ("work_item_metrics_daily."), or "" for none. A reader whose SELECT
// gives an aggregate the name of its column (argMax(x, computed_at) AS x) MUST
// pass it: ClickHouse resolves a bare x in HAVING to that alias, and the test
// would then hold an aggregate inside an aggregate. A qualified name is the
// column of the table.
func (table Table) LiveHaving(qualifier string) string {
	if table.Retracted != "" {
		return "argMax(" + qualifier + table.Retracted + ", " + qualifier + "computed_at) = 0"
	}
	live := make([]string, 0, len(table.Measures)+len(table.NullableMeasures))
	version := qualifier + "computed_at"
	for _, measure := range table.Measures {
		live = append(live, "argMax("+qualifier+measure+", "+version+") != 0")
	}
	for _, measure := range table.NullableMeasures {
		// The tuple keeps a NULL of the newest row: argMax skips NULL values.
		live = append(live, "isNotNull(tupleElement(argMax(tuple("+qualifier+measure+"), "+version+"), 1))")
	}
	return strings.Join(live, " OR ")
}

// LiveRow is the same test for ONE row that is already the newest row of its
// key (a row of a FINAL read, or of a read that took the newest row of each
// key and kept every measure column). qualifier is the table alias with its
// dot ("m."), or "" for none. The result is in parentheses.
//
// A reader that takes an average over rows, counts rows, or lists the keys of
// the table adds it, so a superseded key is not a sample, a row or a key.
func (table Table) LiveRow(qualifier string) string {
	if table.Retracted != "" {
		return "(" + qualifier + table.Retracted + " = 0)"
	}
	live := make([]string, 0, len(table.Measures)+len(table.NullableMeasures))
	for _, measure := range table.Measures {
		live = append(live, qualifier+measure+" != 0")
	}
	for _, measure := range table.NullableMeasures {
		live = append(live, qualifier+measure+" IS NOT NULL")
	}
	return "(" + strings.Join(live, " OR ") + ")"
}

// LiveKeysQuery is the read of the keys of one organization and day whose
// newest row holds a measure. Its arguments are the organization id and the
// day.
func (table Table) LiveKeysQuery() string {
	expressions := make([]string, 0, len(table.Keys))
	for _, column := range table.Keys {
		expressions = append(expressions, column.ReadExpression())
	}
	where := ""
	if table.Where != "" {
		where = " AND (" + table.Where + ")"
	}
	keys := strings.Join(expressions, ", ")
	return "SELECT " + keys + " FROM " + table.Table +
		" WHERE org_id = ? AND " + table.DayColumn + " = ?" + where +
		" GROUP BY " + keys + " HAVING " + table.LiveHaving("") +
		" ORDER BY " + keys
}

// LiveKeyVersionsQuery is LiveKeysQuery with one more column after the key
// columns: the newest computed_at of the key. The writer makes a row of zeros
// strictly newer than it, so the row of zeros and the row it supersedes never
// hold one computed_at (a reader that takes the newest row by argMax or by
// LIMIT 1 BY may take either row of such a pair).
func (table Table) LiveKeyVersionsQuery() string {
	expressions := make([]string, 0, len(table.Keys))
	for _, column := range table.Keys {
		expressions = append(expressions, column.ReadExpression())
	}
	where := ""
	if table.Where != "" {
		where = " AND (" + table.Where + ")"
	}
	keys := strings.Join(expressions, ", ")
	return "SELECT " + keys + ", max(computed_at) FROM " + table.Table +
		" WHERE org_id = ? AND " + table.DayColumn + " = ?" + where +
		" GROUP BY " + keys + " HAVING " + table.LiveHaving("") +
		" ORDER BY " + keys
}

// ScopeTuple is the values of the scope columns of one key, joined. key holds
// the values of Keys in their order.
func (table Table) ScopeTuple(key []string) string {
	values := make([]string, 0, len(table.Scope))
	for _, name := range table.Scope {
		for index, column := range table.Keys {
			if column.Name == name {
				values = append(values, key[index])
			}
		}
	}
	return strings.Join(values, "\x00")
}
