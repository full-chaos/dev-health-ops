package daily

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
	"github.com/full-chaos/dev-health-ops/internal/teamkeytables"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// The census of the team-keyed tables.
//
// A table whose sorting key holds a team id keeps one row for each team id, so
// a row under an id that is no longer produced stays the newest row of its
// key (stale_team_keys.go). The census reads the schema and the source and
// fails when:
//
//   - a table with a team id in its sorting key (a team_id or a scope_id
//     column) has no decision: the shared rule, its own rule, or a written
//     reason why a row of zeros is wrong for it;
//   - a declaration of the shared rule does not agree with the table: a key
//     column, a measure or a Nullable measure that the schema holds and the
//     declaration does not, or the wrong kind for a key column;
//   - a declared table has no call of the rule in the family that writes it;
//   - a file writes one of the tables and is not a declared writer.

// teamKeyColumns are the sorting-key columns that hold a team id.
// compounding_risk_daily holds the team id of its team rows in scope_id.
var teamKeyColumns = map[string]bool{"team_id": true, "scope_id": true}

// teamScopeKeyColumn is the column of the benchmarking outputs that holds a
// team id in its rows of scope_type 'team' (CHAOS-9055).
const teamScopeKeyColumn = "scope_key"

// teamKeyOwnRule are the tables whose writer holds the rule itself, with the
// function that adds the rows of zeros. They are plain MergeTree tables: a row
// of zeros replaces nothing by itself, and the rule holds because every reader
// takes the newest row of a key.
var teamKeyOwnRule = map[string]string{
	"issue_type_metrics_daily":   "withIssueTypeMetricsZeroRows",
	"work_item_completion_daily": "withWorkItemCompletionZeroRows",
}

// teamKeyExempt are the tables that hold a team id (or a scope id) in the
// sorting key and take no row of zeros, each with the reason.
var teamKeyExempt = map[string]string{
	"ai_policy_events": "a row is one policy event of one subject, keyed by the event id; " +
		"it is not a count of a team and a day, and a row of zeros would be an event that did not occur",
	"recommendations_daily": "a row is the result of one rule for one team and window (fired or not fired), not a count; " +
		"the family writes a not-fired row itself, and the reader reads one team id and shows only fired rows",
	"work_item_team_attributions": "a fact table of the attribution of one work item, not a daily count; " +
		"a superseded attribution is replaced by the row of the next attribution run of the item",
	"manual_attribution_fallbacks":               "admin records keyed by a scope, not a derived daily table; scope_id is a project or repository scope",
	"team_memberships":                           "a dimension of the team itself, with its own validity interval; not a derived daily table",
	"team_project_ownership":                     "a dimension of the team itself, with its own validity interval; not a derived daily table",
	"team_repo_ownership":                        "a dimension of the team itself, with its own validity interval; not a derived daily table",
	"team_repo_ownership_evidence":               "the input row keys of a derived team_repo_ownership claim, retired by is_deleted; not a derived daily table",
	"team_sync_policies":                         "configuration of one team; not a derived daily table",
	"work_item_attribution_backstop_scoped_runs": "a ledger of runs; scope_id is the scope of a run, not a team id",
	"work_unit_membership_scoped_runs":           "a ledger of runs; scope_id is the scope of a run, not a team id",
}

// teamValueExempt are the tables that hold a team id in a VALUE column (not in
// the sorting key) and take no row of zeros, each with the reason. A table that
// holds the team id in a value column and is a derived daily table of the
// people pages takes the shared rule with a retraction marker instead
// (teamkeytables.Table.Retracted).
var teamValueExempt = map[string]string{
	"project_team_ownership_groups_current": "a stored copy of the project -> team ownership groups, rebuilt from team_project_ownership, projects and teams by its refresh view; the team is a value of a group, which is keyed by its row key, and a gone group is marked deleted by the next refresh",
	"project_team_ownership_groups_log":     "an append-only log of every change of a project -> team ownership group, keyed by (org, stored stamp, row key); the team is a value of the group as it was when the change was stored, never a daily count of a team",
	"capacity_forecasts":                    "a forecast of one scope written by its own job, replaced by the next forecast of the same key; not a daily count of a team",
	"ci_pipeline_runs":                      "a fact table: one row is one pipeline run, keyed by the run; the team is the attribution of the run when it was stored",
	"coverage_snapshots":                    "a fact table of one coverage snapshot keyed by the snapshot; the team is the attribution of the snapshot when it was stored",
	"team_provider_observations":            "a fact table of what a provider reported for a team (drift review input), keyed by the observation; not derived from a day's compute",
	"test_suite_results":                    "a fact table: one row is one suite result keyed by the result; the team is the attribution of the result when it was stored",
	"work_item_blocked_durations_daily": "a per-item daily fact keyed by (day, provider, work item): one row is one item on one day; the team is the attribution of the item when it was computed. " +
		"It holds the same kind of stale key as the user-level tables (an item that no longer qualifies for a day) and is NOT covered by the change that added the marker column: a follow-up. " +
		"The end of a run stores the blocked rows of its compute newest (settleRunBlockedRows), so the team of the newest row is the team of the day's state rows",
	"work_item_cycle_times": "a fact table: one row is one completed work item keyed by the item; the team is the attribution of the item when it was computed and the next compute of the item replaces the row; the end of a run stores the rows of its compute newest (settleRunCycleRows)",
}

// teamScopeKeyReason is why the benchmarking outputs take no row of zeros.
const teamScopeKeyReason = "a benchmarking output: one result row per metric, scope and period, appended by the benchmarking job and read by no reader; " +
	"scope_key is a team id only in a row of scope_type 'team', and the job reads a team series from the newest row of each key of its source " +
	"and only for an active team (benchmarking.FetchMetricSeriesByScope), so it writes no new row under a superseded id; a row of zeros would be a result that was never computed. " +
	"The one retraction the family writes is on a run of the whole organization with no repository (CHAOS-14052, benchmarking_empty_run_retire.go): " +
	"every key of the day, marked retracted = 1, not a stale team key"

// teamScopeKeyExempt are the tables that hold a team id in scope_key and take
// no row of zeros, each with the reason.
var teamScopeKeyExempt = map[string]string{
	"testops_benchmark_insights":  teamScopeKeyReason,
	"testops_maturity_bands":      teamScopeKeyReason,
	"testops_metric_anomalies":    teamScopeKeyReason,
	"testops_metric_baselines":    teamScopeKeyReason,
	"testops_metric_correlations": teamScopeKeyReason,
	"testops_period_comparisons":  teamScopeKeyReason,
}

// Reasons why a file that writes a team-keyed table is not a writer that
// needs the rule.
const (
	teamKeyWriterUndispatched = "provider sync keeps only the INSERT text of the table, for a prepared manifest an earlier binary stored: no sink writes it, the daily job owns the table"
	teamKeyWriterFixture      = "a fixture of a test-support package"
	teamKeyWriterOwnKeys      = "the ic_finalize family rewrites the keys of the repository partitions with the team of the person (the partition family retracts those) and keeps the stale-key rule of the keys only it makes (supersedeSynthesizedUserKeys)"
)

// teamKeyTableWriters is every file with an INSERT of a table that takes a
// rule: "" for the writer of the family, or the reason why the file needs no
// rule. A new writer fails the census until it is declared here, which is the
// point where its author decides how it keeps the rule.
var teamKeyTableWriters = map[string]map[string]string{
	"work_item_metrics_daily": {
		"internal/jobs/metrics/daily/work_item_native_clickhouse.go":  "",
		"internal/providersync/prepared_retired_work_item_inserts.go": teamKeyWriterUndispatched,
		"internal/testsupport/sessionscenario/sessionscenario.go":     teamKeyWriterFixture,
	},
	"work_item_state_durations_daily": {
		"internal/jobs/metrics/daily/work_item_state_native_clickhouse.go": "",
		"internal/providersync/prepared_retired_work_item_inserts.go":      teamKeyWriterUndispatched,
	},
	"estimate_coverage_metrics_daily": {
		"internal/jobs/metrics/daily/work_item_native_clickhouse.go":  "",
		"internal/providersync/prepared_retired_work_item_inserts.go": teamKeyWriterUndispatched,
	},
	"work_item_user_metrics_daily": {
		"internal/jobs/metrics/daily/work_item_native_clickhouse.go":  "",
		"internal/providersync/prepared_retired_work_item_inserts.go": teamKeyWriterUndispatched,
		"internal/testsupport/crossorg/retracted_people.go":           teamKeyWriterFixture,
	},
	"user_metrics_daily": {
		"internal/jobs/metrics/daily/repouser/clickhouse.go":      "",
		"internal/jobs/metrics/daily/icfinalize/executor.go":      teamKeyWriterOwnKeys,
		"internal/testsupport/sessionscenario/sessionscenario.go": teamKeyWriterFixture,
		"internal/testsupport/crossorg/retracted_people.go":       teamKeyWriterFixture,
	},
	"team_metrics_daily":             {"internal/jobs/metrics/daily/wellbeing_native_clickhouse.go": ""},
	"ai_impact_metrics_daily":        {"internal/jobs/metrics/daily/ai_impact_native_clickhouse.go": ""},
	"ai_governance_coverage_daily":   {"internal/jobs/metrics/daily/ai_governance_native_clickhouse.go": ""},
	"team_cognitive_load_daily":      {"internal/jobs/metrics/daily/team_cognitive_load_clickhouse.go": ""},
	"team_complexity_daily":          {"internal/jobs/metrics/daily/team_complexity_clickhouse.go": ""},
	"ic_landscape_rolling_30d":       {"internal/jobs/metrics/daily/icfinalize/executor.go": ""},
	"compounding_risk_daily":         {"internal/jobs/metrics/daily/compoundingrisk/clickhouse.go": ""},
	"issue_type_metrics_daily":       {"internal/jobs/metrics/workitemengine/inserts.go": ""},
	"work_item_completion_daily":     {"internal/jobs/metrics/workitemengine/inserts.go": ""},
	"testops_test_metrics_daily":     {"internal/jobs/metrics/daily/testops_native_clickhouse.go": ""},
	"testops_release_confidence":     {"internal/jobs/metrics/daily/testops_risk_native_clickhouse.go": ""},
	"testops_quality_drag":           {"internal/jobs/metrics/daily/testops_risk_native_clickhouse.go": ""},
	"testops_pipeline_stability":     {"internal/jobs/metrics/daily/testops_risk_native_clickhouse.go": ""},
	"testops_coverage_metrics_daily": {"internal/jobs/metrics/daily/testops_native_clickhouse.go": ""},
	"testops_pipeline_metrics_daily": {"internal/jobs/metrics/daily/testops_native_clickhouse.go": ""},
	"incident_metrics_daily":         {"internal/jobs/metrics/daily/incident_native_clickhouse.go": ""},
	"deploy_metrics_daily":           {"internal/jobs/metrics/daily/deploy_native_clickhouse.go": ""},
	"repo_metrics_daily": {
		"internal/jobs/metrics/daily/repouser/clickhouse.go":      "",
		"internal/testsupport/sessionscenario/sessionscenario.go": teamKeyWriterFixture,
	},
}

// censusColumn is one column of a table of the schema.
type censusColumn struct {
	name, typ string
	// defaulted is the DEFAULT expression ("" for none).
	defaulted string
}

// censusTable is one table of the schema.
type censusTable struct {
	name, engine string
	columns      []censusColumn
	sortingKey   []string // the column of each element of ORDER BY
}

// splitTopLevel splits on commas that are outside parentheses and quotes.
func splitTopLevel(text string) []string {
	var parts []string
	depth, start, quoted := 0, 0, false
	for index := 0; index < len(text); index++ {
		switch character := text[index]; {
		case character == '\'' && (index == 0 || text[index-1] != '\\'):
			quoted = !quoted
		case quoted:
		case character == '(':
			depth++
		case character == ')':
			depth--
		case character == ',' && depth == 0:
			parts = append(parts, strings.TrimSpace(text[start:index]))
			start = index + 1
		}
	}
	return append(parts, strings.TrimSpace(text[start:]))
}

// balanced returns the text inside the parentheses that open at text[open].
func balanced(t *testing.T, text string, open int) string {
	t.Helper()
	depth, quoted := 0, false
	for index := open; index < len(text); index++ {
		switch character := text[index]; {
		case character == '\'' && text[index-1] != '\\':
			quoted = !quoted
		case quoted:
		case character == '(':
			depth++
		case character == ')':
			depth--
			if depth == 0 {
				return text[open+1 : index]
			}
		}
	}
	t.Fatalf("unbalanced parentheses in %q", text[open:min(len(text), open+80)])
	return ""
}

var (
	censusCreateTable = regexp.MustCompile(`(?is)CREATE TABLE\s+(?:IF NOT EXISTS\s+)?` + "`?" + `(\w+)` + "`?" + `\s*\(`)
	censusEngine      = regexp.MustCompile(`(?i)\)\s*ENGINE\s*=\s*(\w+(?:\([^)]*\))?)`)
	censusOrderBy     = regexp.MustCompile(`(?i)\bORDER BY\s+`)
	censusKeyColumn   = regexp.MustCompile(`^(?:\w+\()*` + "`?" + `(\w+)` + "`?")
	censusColumnHead  = regexp.MustCompile("^`?(\\w+)`?\\s+(.*)$")
	censusDropTable   = regexp.MustCompile(`(?im)^\s*DROP TABLE\s+(?:IF EXISTS\s+)?` + "`?" + `(\w+)` + "`?" + `\s*;`)
	// censusAlterBlock is one ALTER TABLE statement over several lines, as migration 141 has it: columns are added
	// and the sorting key is rewritten in the same statement.
	censusAlterBlock     = regexp.MustCompile(`(?is)\bALTER TABLE\s+(\w+)\s+([^;]*?MODIFY ORDER BY\s*\([^;]*);`)
	censusBlockAddition  = regexp.MustCompile(`(?is)ADD COLUMN\s+(?:IF NOT EXISTS\s+)?` + "`?" + `(\w+)` + "`?" + `\s+([^,;\n]+?)\s*,`)
	censusModifyOrder    = regexp.MustCompile(`(?is)MODIFY ORDER BY\s*\(`)
	censusCommentLine    = regexp.MustCompile(`(?m)^\s*--.*$`)
	censusAlterStatement = regexp.MustCompile(`(?is)\bALTER TABLE\s+` + "`?" + `(\w+)` + "`?" + `\s+([^;]*);`)
	censusModifyColumn   = regexp.MustCompile(`(?is)^MODIFY COLUMN\s+(?:IF EXISTS\s+)?` + "`?" + `(\w+)` + "`?" + `\s+(\S.*)$`)
	censusAddColumn      = regexp.MustCompile(`(?im)^\s*ALTER TABLE\s+(\w+)\s+ADD COLUMN\s+(?:IF NOT EXISTS\s+)?` + "`?" + `(\w+)` + "`?" + `\s+([^;\n]+);`)
)

// parseCensusTables reads every CREATE TABLE of a piece of SQL.
func parseCensusTables(t *testing.T, sql string) []censusTable {
	t.Helper()
	var tables []censusTable
	for _, match := range censusCreateTable.FindAllStringSubmatchIndex(sql, -1) {
		table := censusTable{name: sql[match[2]:match[3]]}
		body := balanced(t, sql, match[1]-1)
		for _, definition := range splitTopLevel(body) {
			head := censusColumnHead.FindStringSubmatch(definition)
			if head == nil {
				t.Fatalf("table %s: cannot read the column definition %q", table.name, definition)
			}
			column := censusColumn{name: head[1], typ: head[2]}
			if at := strings.Index(column.typ, " DEFAULT "); at >= 0 {
				column.typ, column.defaulted = strings.TrimSpace(column.typ[:at]), strings.TrimSpace(column.typ[at+len(" DEFAULT "):])
			}
			table.columns = append(table.columns, column)
		}
		rest := sql[match[1]-1+len(body)+1:]
		if next := censusCreateTable.FindStringIndex(rest); next != nil {
			rest = rest[:next[0]]
		}
		if engine := censusEngine.FindStringSubmatch(rest); engine != nil {
			table.engine = engine[1]
		}
		if order := censusOrderBy.FindStringIndex(rest); order != nil {
			expression := rest[order[1]:]
			if strings.HasPrefix(expression, "(") {
				expression = balanced(t, expression, 0)
			} else {
				expression = strings.Fields(expression)[0]
			}
			for _, element := range splitTopLevel(expression) {
				column := censusKeyColumn.FindStringSubmatch(element)
				if column == nil {
					t.Fatalf("table %s: cannot read the sorting-key element %q", table.name, element)
				}
				table.sortingKey = append(table.sortingKey, column[1])
			}
		}
		tables = append(tables, table)
	}
	return tables
}

// loadCensusTables reads the tables of the head and of the migrations after
// it. A measurement that found no table fails.
func loadCensusTables(t *testing.T) map[string]censusTable {
	t.Helper()
	baseline, err := chmigrate.LoadBaseline()
	if err != nil {
		t.Fatalf("load the schema baseline: %v", err)
	}
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatalf("load the migrations after the head: %v", err)
	}
	tables := map[string]censusTable{}
	for _, object := range baseline.Objects {
		if object.IsView() {
			continue
		}
		parsed := parseCensusTables(t, object.Create)
		if len(parsed) != 1 || parsed[0].name != object.Name {
			t.Fatalf("baseline object %s: read %d table(s) from its CREATE statement", object.Name, len(parsed))
		}
		tables[object.Name] = parsed[0]
	}
	for _, file := range chain {
		applyCensusSortingKeyAlters(t, tables, file)
		applyCensusModifyColumns(t, tables, file)
		for _, table := range parseCensusTables(t, file.SQL) {
			tables[table.name] = table
		}
		// A table that a migration drops is no longer a table of the schema.
		for _, match := range censusDropTable.FindAllStringSubmatch(file.SQL, -1) {
			delete(tables, match[1])
		}
		// A column that a later migration adds (ALTER TABLE ... ADD COLUMN) is a
		// column of the table: the census reads the head and what follows it.
		for _, match := range censusAddColumn.FindAllStringSubmatch(file.SQL, -1) {
			table, known := tables[match[1]]
			if !known {
				t.Fatalf("migration %s adds column %s to table %s, which the schema read does not hold", file.Version, match[2], match[1])
			}
			column := censusColumn{name: match[2], typ: strings.TrimSpace(match[3])}
			if at := strings.Index(column.typ, " DEFAULT "); at >= 0 {
				column.typ, column.defaulted = strings.TrimSpace(column.typ[:at]), strings.TrimSpace(column.typ[at+len(" DEFAULT "):])
			}
			present := false
			for index := range table.columns {
				if table.columns[index].name == column.name {
					table.columns[index], present = column, true
				}
			}
			if !present {
				table.columns = append(table.columns, column)
			}
			tables[match[1]] = table
		}
	}
	if len(tables) < 50 {
		t.Fatalf("read %d tables from the schema: the census did not measure", len(tables))
	}
	for _, name := range []string{"work_item_metrics_daily", "compounding_risk_daily", "teams"} {
		if len(tables[name].sortingKey) == 0 || len(tables[name].columns) == 0 {
			t.Fatalf("table %s has no sorting key or no column in the census read: the census did not measure", name)
		}
	}
	return tables
}

// applyCensusSortingKeyAlters reads the ALTER TABLE statements of a migration that add a column and rewrite the
// sorting key in one statement (ClickHouse allows a new column in the key only in the ALTER that adds it).
func applyCensusSortingKeyAlters(t *testing.T, tables map[string]censusTable, file chmigrate.ChainFile) {
	t.Helper()
	sql := censusCommentLine.ReplaceAllString(file.SQL, "")
	for _, match := range censusAlterBlock.FindAllStringSubmatch(sql, -1) {
		table, known := tables[match[1]]
		if !known {
			t.Fatalf("migration %s alters the sorting key of table %s, which the schema read does not hold", file.Version, match[1])
		}
		body := match[2]
		for _, added := range censusBlockAddition.FindAllStringSubmatch(body, -1) {
			column := censusColumn{name: added[1], typ: strings.TrimSpace(added[2])}
			present := false
			for index := range table.columns {
				if table.columns[index].name == column.name {
					table.columns[index], present = column, true
				}
			}
			if !present {
				table.columns = append(table.columns, column)
			}
		}
		at := censusModifyOrder.FindStringIndex(body)
		expression := balanced(t, body, at[1]-1)
		table.sortingKey = nil
		for _, element := range splitTopLevel(expression) {
			column := censusKeyColumn.FindStringSubmatch(strings.TrimSpace(element))
			if column == nil {
				t.Fatalf("table %s: cannot read the sorting-key element %q", table.name, element)
			}
			table.sortingKey = append(table.sortingKey, column[1])
		}
		tables[match[1]] = table
	}
}

// applyCensusModifyColumns reads the MODIFY COLUMN clauses of a migration's ALTER TABLE statements: the column
// keeps its place and takes the new type (migrations 124 and 128 turn counters into Float64 this way).
func applyCensusModifyColumns(t *testing.T, tables map[string]censusTable, file chmigrate.ChainFile) {
	t.Helper()
	sql := censusCommentLine.ReplaceAllString(file.SQL, "")
	for _, match := range censusAlterStatement.FindAllStringSubmatch(sql, -1) {
		for _, clause := range splitTopLevel(match[2]) {
			modify := censusModifyColumn.FindStringSubmatch(strings.TrimSpace(clause))
			if modify == nil {
				continue
			}
			table, known := tables[match[1]]
			if !known {
				t.Fatalf("migration %s modifies column %s of table %s, which the schema read does not hold", file.Version, modify[1], match[1])
			}
			typ, defaulted := strings.TrimSpace(modify[2]), ""
			if at := strings.Index(typ, " DEFAULT "); at >= 0 {
				typ, defaulted = strings.TrimSpace(typ[:at]), strings.TrimSpace(typ[at+len(" DEFAULT "):])
			}
			found := false
			for index := range table.columns {
				if table.columns[index].name == modify[1] {
					table.columns[index].typ, found = typ, true
					if defaulted != "" {
						table.columns[index].defaulted = defaulted
					}
				}
			}
			if !found {
				t.Fatalf("migration %s modifies column %s of table %s, which the schema read does not hold", file.Version, modify[1], match[1])
			}
			tables[match[1]] = table
		}
	}
}

func (table censusTable) teamKeyed() bool {
	for _, column := range table.sortingKey {
		if teamKeyColumns[column] {
			return true
		}
	}
	return false
}

// holdsTeamID says whether any column of the table holds a team id, in the
// sorting key or not (CHAOS-9135): a table whose team is a value column is a
// team table too, and a stale row of it is the same defect. A scope_key column
// holds one too (CHAOS-9055).
func (table censusTable) holdsTeamID() bool {
	for _, column := range table.columns {
		if teamKeyColumns[column.name] || column.name == teamScopeKeyColumn {
			return true
		}
	}
	return false
}

func (table censusTable) holdsScopeKey() bool {
	for _, column := range table.columns {
		if column.name == teamScopeKeyColumn {
			return true
		}
	}
	return false
}

func TestEveryTeamKeyedTableCensusHasADecision(t *testing.T) {
	tables := loadCensusTables(t)
	shared := map[string]bool{}
	for _, table := range StaleTeamKeyTables() {
		if shared[table.Table] {
			t.Errorf("table %s is declared twice in StaleTeamKeyTables", table.Table)
		}
		shared[table.Table] = true
	}
	teamKeyed := 0
	for name, table := range tables {
		if !table.holdsTeamID() {
			continue
		}
		teamKeyed++
		decisions := 0
		if shared[name] {
			decisions++
		}
		if _, own := teamKeyOwnRule[name]; own {
			decisions++
		}
		if reason, exempt := teamKeyExempt[name]; exempt {
			decisions++
			if len(strings.TrimSpace(reason)) < 40 {
				t.Errorf("table %s is exempt with no written reason", name)
			}
		}
		if reason, exempt := teamValueExempt[name]; exempt {
			decisions++
			if len(strings.TrimSpace(reason)) < 40 {
				t.Errorf("table %s is exempt with no written reason", name)
			}
			if table.teamKeyed() {
				t.Errorf("table %s is exempt as a table with a team id in a VALUE column and holds it in its sorting key: use teamKeyExempt", name)
			}
		}
		if reason, exempt := teamScopeKeyExempt[name]; exempt {
			decisions++
			if len(strings.TrimSpace(reason)) < 40 {
				t.Errorf("table %s is exempt with no written reason", name)
			}
			if !table.holdsScopeKey() {
				t.Errorf("table %s is exempt as a table with a team id in scope_key and has no scope_key column", name)
			}
		}
		if decisions != 1 {
			t.Errorf("table %s holds a team id in a column (sorting key %v) and has %d decision(s), want exactly 1: "+
				"declare it in StaleTeamKeyTables (the shared rule), in teamKeyOwnRule, or in teamKeyExempt / teamValueExempt with the reason",
				name, table.sortingKey, decisions)
		}
	}
	if teamKeyed < len(shared)-len(teamlessRetractedTables)+len(teamKeyOwnRule) {
		t.Fatalf("the schema read holds %d team-keyed table(s): the census did not measure", teamKeyed)
	}
	// A decision for a table that the schema does not hold as team-keyed is
	// stale.
	for _, name := range decidedTeamKeyTables() {
		if _, teamless := teamlessRetractedTables[name]; teamless {
			// A registry table with no team column by design (teamlessRetractedTables).
			continue
		}
		if table, known := tables[name]; !known || !table.holdsTeamID() {
			t.Errorf("table %s has a decision in the census and holds no team id column in the schema", name)
		}
	}
}

func decidedTeamKeyTables() []string {
	var names []string
	for _, table := range StaleTeamKeyTables() {
		names = append(names, table.Table)
	}
	for name := range teamKeyOwnRule {
		names = append(names, name)
	}
	for name := range teamKeyExempt {
		names = append(names, name)
	}
	for name := range teamValueExempt {
		names = append(names, name)
	}
	for name := range teamScopeKeyExempt {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// The census reads a column at the type the migrations leave it: migrations 124
// and 128 turn these counters into Float64 with ALTER TABLE ... MODIFY COLUMN.
func TestCensusReadsTheCounterTypesTheMigrationsLeave(t *testing.T) {
	tables := loadCensusTables(t)
	for _, want := range []struct{ table, column string }{
		{"team_metrics_daily", "commits_count"},
		{"team_complexity_daily", "loc_total"},
		{"ai_impact_metrics_daily", "prs_total"},
		{"compounding_risk_daily", "merged_prs_30d"},
	} {
		got := ""
		for _, column := range tables[want.table].columns {
			if column.name == want.column {
				got = column.typ
			}
		}
		if !strings.Contains(got, "Float64") {
			t.Errorf("the census reads %s.%s as %q; the migrations leave it Float64", want.table, want.column, got)
		}
	}
}

// The declaration of each table of the shared rule against the schema: the
// rule builds its read and its row of zeros from the declaration alone, so a
// column that the declaration does not hold is a column the rule gets wrong.
func TestEveryStaleKeyTableCensusDeclarationAgreesWithTheSchema(t *testing.T) {
	tables := loadCensusTables(t)
	for _, declared := range StaleTeamKeyTables() {
		t.Run(declared.Table, func(t *testing.T) {
			if err := declared.Valid(); err != nil {
				t.Fatal(err)
			}
			table, known := tables[declared.Table]
			if !known {
				t.Fatalf("the schema holds no table %s", declared.Table)
			}
			if table.engine != "ReplacingMergeTree(computed_at)" {
				t.Errorf("engine %q: the shared rule needs ReplacingMergeTree(computed_at), where the row of zeros replaces the row it supersedes",
					table.engine)
			}
			columns := map[string]censusColumn{}
			for _, column := range table.columns {
				columns[column.name] = column
			}
			// The keys are the sorting key without org_id and the day, in the
			// order of the sorting key.
			var wantKeys, gotKeys []string
			for _, column := range table.sortingKey {
				if column != "org_id" && column != declared.DayColumn {
					wantKeys = append(wantKeys, column)
				}
			}
			for _, key := range declared.Keys {
				gotKeys = append(gotKeys, key.Name)
				kind := map[string]teamkeytables.KeyKind{
					"Nullable(String)": teamkeytables.KeyNullableString, "UUID": teamkeytables.KeyUUID, "Nullable(UUID)": teamkeytables.KeyNullableUUID,
				}[columns[key.Name].typ] // every other type is read and stored as text
				if key.Kind != kind {
					t.Errorf("key column %s has type %s and is declared as kind %d, want kind %d",
						key.Name, columns[key.Name].typ, key.Kind, kind)
				}
			}
			if !reflect.DeepEqual(gotKeys, wantKeys) {
				t.Errorf("declared keys %v, the sorting key holds %v", gotKeys, wantKeys)
			}
			if !contains(table.sortingKey, "org_id") || !contains(table.sortingKey, declared.DayColumn) ||
				columns[declared.DayColumn].typ != "Date" {
				t.Errorf("the sorting key %v must hold org_id and the Date column %s", table.sortingKey, declared.DayColumn)
			}
			if declared.Retracted != "" {
				// A table whose team is a VALUE column: the declaration holds the
				// sorting key, the marker and the columns the row of zeros copies.
				// A table of teamlessRetractedTables holds no team at all.
				if _, teamless := teamlessRetractedTables[declared.Table]; teamless {
					if declared.TeamColumn != "" || len(declared.Carried) != 0 {
						t.Errorf("a team-less table declares no team column and carries nothing, got %q and %v", declared.TeamColumn, declared.Carried)
					}
					for name := range columns {
						if teamKeyColumns[name] {
							t.Errorf("a team-less table has the team column %q: declare it", name)
						}
					}
				} else {
					if !teamKeyColumns[declared.TeamColumn] || contains(gotKeys, declared.TeamColumn) {
						t.Errorf("team column %q must be a team-id VALUE column of the table (not in the sorting key)", declared.TeamColumn)
					}
					if _, exists := columns[declared.TeamColumn]; !exists {
						t.Errorf("team column %q is not a column of the table", declared.TeamColumn)
					}
				}
				marker, exists := columns[declared.Retracted]
				if !exists || marker.typ != "UInt8" || strings.TrimSpace(marker.defaulted) != "0" {
					t.Errorf("marker column %q must be a UInt8 DEFAULT 0 column of the table, got %+v", declared.Retracted, marker)
				}
				for _, carried := range declared.Carried {
					if _, exists := columns[carried.Name]; !exists {
						t.Errorf("carried column %q is not a column of the table", carried.Name)
					}
				}
				for _, scope := range declared.Scope {
					if !contains(gotKeys, scope) {
						t.Errorf("scope column %q must be a key column", scope)
					}
				}
				if len(declared.Measures)+len(declared.NullableMeasures)+len(declared.Counts)+len(declared.Marker) != 0 {
					t.Errorf("a table with a marker column declares no measure: a row of zeros is told by the marker, not by a measure")
				}
				if columns["computed_at"].name == "" {
					t.Errorf("the table has no computed_at column")
				}
				return
			}
			if !teamKeyColumns[declared.TeamColumn] || !contains(gotKeys, declared.TeamColumn) {
				t.Errorf("team column %q is not a team-id key column of the table", declared.TeamColumn)
			}
			for _, scope := range declared.Scope {
				if !contains(gotKeys, scope) || scope == declared.TeamColumn {
					t.Errorf("scope column %q must be a key column other than the team column", scope)
				}
			}
			// Every column has one role.
			roles := map[string]string{"org_id": "organization", declared.DayColumn: "day", "computed_at": "version"}
			claim := func(role string, names []string) {
				for _, name := range names {
					if previous, taken := roles[name]; taken {
						t.Errorf("column %s is declared as %s and as %s", name, previous, role)
					}
					roles[name] = role
				}
			}
			claim("key", gotKeys)
			claim("measure", declared.Measures)
			claim("nullable measure", declared.NullableMeasures)
			claim("label", declared.Labels)
			claim("configuration", declared.Configuration)
			for name, role := range roles {
				column, exists := columns[name]
				if !exists {
					t.Errorf("declared %s column %s is not a column of the table", role, name)
					continue
				}
				nullable := strings.HasPrefix(column.typ, "Nullable(")
				switch role {
				case "measure":
					if nullable {
						t.Errorf("measure %s is %s: declare it in NullableMeasures, where a row of zeros holds NULL", name, column.typ)
					}
				case "nullable measure":
					if !nullable {
						t.Errorf("nullable measure %s is %s: declare it in Measures", name, column.typ)
					}
				}
				// A row of zeros leaves every measure, label and
				// configuration column to its default: that must be 0, the
				// empty text or NULL.
				if role != "organization" && role != "day" && role != "version" && role != "key" {
					switch strings.TrimSuffix(column.defaulted, ".") {
					case "", "0", "''", "NULL":
					default:
						t.Errorf("%s column %s has DEFAULT %s: a row of zeros would hold that value", role, name, column.defaulted)
					}
				}
			}
			// The count columns are every unsigned column outside the sorting
			// key, and each is a measure. A table with none declares its
			// marker columns, which are measures too. A reader's test of a
			// row of zeros is built from them (MarkerColumns).
			// A counter that a migration widened to Float64 (CHAOS-9601, 9604: a team's
			// share of a count) stays a count: a row of zeros still holds 0 in it.
			var unsigned []string
			for _, column := range table.columns {
				if strings.HasPrefix(column.typ, "UInt") && !contains(table.sortingKey, column.name) {
					unsigned = append(unsigned, column.name)
				}
			}
			sort.Strings(unsigned)
			declaredCounts := append([]string(nil), declared.Counts...)
			sort.Strings(declaredCounts)
			var unsignedCounts []string
			for _, name := range declaredCounts {
				if column := columns[name]; column.typ == "Float64" {
					continue
				}
				unsignedCounts = append(unsignedCounts, name)
			}
			if !reflect.DeepEqual(unsignedCounts, unsigned) && (len(unsignedCounts) > 0 || len(unsigned) > 0) {
				t.Errorf("declared counts %v (Float64 counters aside: %v), the unsigned columns outside the sorting key are %v", declaredCounts, unsignedCounts, unsigned)
			}
			for _, column := range append(append([]string(nil), declared.Counts...), declared.Marker...) {
				if !contains(declared.Measures, column) {
					t.Errorf("count or marker column %s is not a measure: the rule would not read it and a reader would", column)
				}
			}
			if (len(declared.Counts) == 0) == (len(declared.Marker) == 0) {
				t.Errorf("the table declares %d count column(s) and %d marker column(s): a table with no count column declares its marker, and only such a table",
					len(declared.Counts), len(declared.Marker))
			}
			if len(declared.MarkerColumns()) == 0 {
				t.Errorf("the table has no marker column for a reader")
			}
			for _, column := range table.columns {
				if _, declaredRole := roles[column.name]; !declaredRole {
					t.Errorf("column %s (%s) has no role in the declaration: declare it as a measure, a Nullable measure, "+
						"a label or configuration, so that the rule reads it and a row of zeros is right for it", column.name, column.typ)
				}
			}
			if columns["computed_at"].name == "" {
				t.Errorf("the table has no computed_at column")
			}
		})
	}
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

// parseDailyPackage parses the non-test files of this package.
func parseDailyPackage(t *testing.T) map[string]*ast.File {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read the package directory: %v", err)
	}
	files := map[string]*ast.File{}
	fileSet := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fileSet, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		files[name] = file
	}
	if len(files) < 50 || files["stale_team_keys.go"] == nil {
		t.Fatalf("parsed %d file(s) of the package: the census did not measure", len(files))
	}
	return files
}

// Every table of the shared rule has a call of the rule in a family of this
// package, and every table with its own rule has a call of its function.
func TestEveryStaleKeyTableCensusHasACallOfTheRule(t *testing.T) {
	files := parseDailyPackage(t)

	// The declarations: the variable of each Table literal of package
	// teamkeytables, by table.
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatalf("module root: %v", err)
	}
	declarations, err := parser.ParseFile(token.NewFileSet(),
		filepath.Join(root, "internal", "teamkeytables", "teamkeytables.go"), nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse the declarations: %v", err)
	}
	tableOfVariable := map[string]string{}
	ast.Inspect(declarations, func(node ast.Node) bool {
		spec, isSpec := node.(*ast.ValueSpec)
		if !isSpec || len(spec.Names) != 1 || len(spec.Values) != 1 {
			return true
		}
		literal, isLiteral := spec.Values[0].(*ast.CompositeLit)
		if !isLiteral {
			return true
		}
		if typ, isIdent := literal.Type.(*ast.Ident); !isIdent || typ.Name != "Table" {
			return true
		}
		for _, element := range literal.Elts {
			pair, isPair := element.(*ast.KeyValueExpr)
			if !isPair {
				continue
			}
			if key, isIdent := pair.Key.(*ast.Ident); isIdent && key.Name == "Table" {
				if value, isBasic := pair.Value.(*ast.BasicLit); isBasic {
					name, _ := strconv.Unquote(value.Value)
					tableOfVariable[spec.Names[0].Name] = name
				}
			}
		}
		return true
	})
	listed := map[string]bool{}
	for _, table := range StaleTeamKeyTables() {
		listed[table.Table] = true
	}
	if len(tableOfVariable) != len(listed) || len(listed) == 0 {
		t.Errorf("package teamkeytables declares %d Table variable(s) and lists %d: every declaration must be listed",
			len(tableOfVariable), len(listed))
	}

	// The calls, outside the file of the rule.
	called := map[string][]string{}
	calledInFamily := map[string][]string{}
	calledForRun := map[string]bool{}
	calledFunctions := map[string]bool{}
	for name, file := range files {
		ast.Inspect(file, func(node ast.Node) bool {
			call, isCall := node.(*ast.CallExpr)
			if !isCall {
				return true
			}
			function, isIdent := call.Fun.(*ast.Ident)
			if !isIdent {
				return true
			}
			calledFunctions[function.Name] = true
			if name == "stale_team_keys.go" || (function.Name != "supersedeStaleTeamKeys" &&
				function.Name != "supersedeStaleTeamKeysAt" && function.Name != "retractStaleTeamKeysOfRun") {
				return true
			}
			if len(call.Args) < 3 {
				t.Errorf("%s: a call of %s with %d argument(s)", name, function.Name, len(call.Args))
				return true
			}
			selector, isSelector := call.Args[2].(*ast.SelectorExpr)
			if !isSelector || tableOfVariable[selector.Sel.Name] == "" {
				t.Errorf("%s: a call of %s must name a declared table of package teamkeytables as its table", name, function.Name)
				return true
			}
			if pkg, isIdent := selector.X.(*ast.Ident); !isIdent || pkg.Name != "teamkeytables" {
				t.Errorf("%s: a call of %s must name a declared table of package teamkeytables as its table", name, function.Name)
				return true
			}
			table := tableOfVariable[selector.Sel.Name]
			called[table] = append(called[table], name)
			if function.Name != "retractStaleTeamKeysOfRun" {
				calledInFamily[table] = append(calledInFamily[table], name)
			} else {
				calledForRun[table] = true
			}
			return true
		})
	}
	for table := range listed {
		if len(called[table]) == 0 {
			t.Errorf("table %s is declared for the shared rule and no family calls the rule for it: "+
				"its rows under a superseded team id stay the newest rows of their keys", table)
		}
	}
	// A partition never decides a key that another partition of the run can
	// write. The tables whose keys are shared between the partitions of a
	// run are decided once for the run (RunStaleKeyTables, in
	// stale_team_keys_run.go) and by no family. A family of a partition may
	// call the rule only for a table whose key scope is the repository: a
	// repository is in one partition of a run.
	runTables := map[string]bool{}
	for _, table := range RunStaleKeyTables() {
		runTables[table.Table] = true
		if !listed[table.Table] {
			t.Errorf("run-level table %s is not a declared table", table.Table)
		}
		if files := calledInFamily[table.Table]; len(files) > 0 {
			t.Errorf("table %s is decided once for a run and %v also call the rule for it: "+
				"a partition would write a row of zeros over a row another partition just wrote", table.Table, files)
		}
		if !contains(called[table.Table], "stale_team_keys_run.go") {
			t.Errorf("run-level table %s has no call of the rule in stale_team_keys_run.go", table.Table)
		}
	}
	for table := range calledForRun {
		if !runTables[table] {
			t.Errorf("table %s is decided once for a run and is not in RunStaleKeyTables", table)
		}
	}
	partitionFamilyFiles := map[string]bool{}
	for name, file := range files {
		ast.Inspect(file, func(node ast.Node) bool {
			function, isFunction := node.(*ast.FuncDecl)
			if isFunction && function.Recv != nil && function.Name.Name == "ComputeFamily" {
				partitionFamilyFiles[name] = true
			}
			return true
		})
	}
	if len(partitionFamilyFiles) < 10 {
		t.Fatalf("found %d file(s) with a partition family: the census did not measure", len(partitionFamilyFiles))
	}
	for _, declared := range StaleTeamKeyTables() {
		for _, file := range calledInFamily[declared.Table] {
			if partitionFamilyFiles[file] && !reflect.DeepEqual(declared.Scope, []string{"repo_id"}) {
				t.Errorf("%s holds a partition family and calls the rule for %s, whose key scope is %v, not the repository: "+
					"decide such a table once for the run (RunStaleKeyTables)", file, declared.Table, declared.Scope)
			}
		}
	}

	for table, function := range teamKeyOwnRule {
		if !calledFunctions[function] {
			t.Errorf("table %s holds its own rule in %s, and no file of the package calls it", table, function)
		}
	}
}

// Every file that writes one of the tables is a declared writer.
func TestEveryWriterOfATeamKeyedTableCensusIsDeclared(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatalf("module root: %v", err)
	}
	wanted := map[string]bool{}
	for _, table := range StaleTeamKeyTables() {
		wanted[table.Table] = true
	}
	for table := range teamKeyOwnRule {
		wanted[table] = true
	}
	for table := range wanted {
		if len(teamKeyTableWriters[table]) == 0 {
			t.Errorf("table %s has no declared writer", table)
		}
	}
	for table := range teamKeyTableWriters {
		if !wanted[table] {
			t.Errorf("table %s has declared writers and takes no rule", table)
		}
	}
	patterns := map[string]*regexp.Regexp{}
	for table := range wanted {
		patterns[table] = regexp.MustCompile(`(?i)\bINSERT\s+INTO\s+` + "`?" + regexp.QuoteMeta(table) + "`?" + `(\s|\()`)
	}
	found := map[string]map[string]bool{}
	walked := 0
	for _, tree := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			walked++
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			for table, pattern := range patterns {
				if pattern.Match(source) {
					if found[table] == nil {
						found[table] = map[string]bool{}
					}
					found[table][filepath.ToSlash(relative)] = true
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", tree, err)
		}
	}
	if walked < 1000 {
		t.Fatalf("walked %d source file(s): the census did not measure", walked)
	}
	for table := range wanted {
		familyWriters := 0
		for file, reason := range teamKeyTableWriters[table] {
			if !found[table][file] {
				t.Errorf("%s is a declared writer of %s and holds no INSERT of it", file, table)
			}
			if reason == "" {
				familyWriters++
			}
		}
		if familyWriters != 1 {
			t.Errorf("table %s has %d declared family writer(s), want 1", table, familyWriters)
		}
		for file := range found[table] {
			if _, declared := teamKeyTableWriters[table][file]; !declared {
				t.Errorf("%s writes %s and is not a declared writer: a second writer of a team-keyed table must keep the "+
					"stale-key rule (stale_team_keys.go) or be declared in teamKeyTableWriters with the reason it needs none",
					file, table)
			}
		}
	}
}

// The tables that the end of a run of the whole organization supersedes
// outside the run's repositories (OrganizationRunStaleKeyTables) are exactly
// the tables of the rule whose key scope is the repository: a new table of
// that kind is in the list, and a table of another kind is not.
// teamlessRetractedTables are the registry tables with a Retracted marker and NO team column (acp, 2026-11-19): one row
// for each (repository, day) whose team is the owner of the repository at the read. They take the same rule; the
// declaration census checks that they hold no team column instead of checking their team column.
var teamlessRetractedTables = map[string]string{
	"incident_metrics_daily": "a pooled delivery table of one row per (repository, day); the team is the repository owner at the read",
	"deploy_metrics_daily":   "a pooled delivery table of one row per (repository, day); the team is the repository owner at the read",
	"repo_metrics_daily":     "a pooled delivery table of one row per (repository, day); the team is the repository owner at the read",
}

// runScopeOnlyTables are the repository-scoped tables whose keys only a run of the repository supersedes: the end of a run
// of the whole organization does NOT supersede their keys of a repository that is in no partition (acp, 2026-11-19: a run
// never retires keys outside its own set of repositories).
var runScopeOnlyTables = map[string]string{
	"testops_pipeline_metrics_daily": "a pooled daily table (migration 164): only the partition that computes the repository retires its day",
	"incident_metrics_daily":         "a pooled daily table (migration 164): only the partition that computes the repository retires its day",
	"deploy_metrics_daily":           "a pooled daily table (migration 164): only the partition that computes the repository retires its day",
	"repo_metrics_daily":             "a pooled daily table (migration 164): only the partition that computes the repository retires its day",
}

func TestTheOrganizationRunTablesAreTheRepositoryScopedTablesCensus(t *testing.T) {
	listed := map[string]bool{}
	for _, table := range OrganizationRunStaleKeyTables() {
		listed[table.Table] = true
	}
	runLevel := map[string]bool{}
	for _, table := range RunStaleKeyTables() {
		runLevel[table.Table] = true
	}
	repositoryScoped := 0
	for _, table := range StaleTeamKeyTables() {
		byRepository := len(table.Scope) == 1 && table.Scope[0] == "repo_id"
		if byRepository {
			repositoryScoped++
		}
		if _, runOnly := runScopeOnlyTables[table.Table]; runOnly {
			if !byRepository || listed[table.Table] {
				t.Errorf("%s is a run-scope-only table: its key scope must be the repository and it must not be in OrganizationRunStaleKeyTables", table.Table)
			}
			repositoryScoped--
			continue
		}
		switch {
		case byRepository && !listed[table.Table]:
			t.Errorf("%s has the repository as its key scope and is not in OrganizationRunStaleKeyTables: the end of a run of the whole "+
				"organization must supersede its keys of a repository that is in no partition", table.Table)
		case !byRepository && listed[table.Table]:
			t.Errorf("%s is in OrganizationRunStaleKeyTables and its key scope is %v, not the repository", table.Table, table.Scope)
		case listed[table.Table] && runLevel[table.Table]:
			t.Errorf("%s is in both run-level lists", table.Table)
		}
	}
	for table := range runScopeOnlyTables {
		if _, declared := teamkeytables.ByTable(table); !declared {
			t.Errorf("stale runScopeOnlyTables entry %s: no such registry table", table)
		}
	}
	for table := range teamlessRetractedTables {
		if declared, ok := teamkeytables.ByTable(table); !ok || declared.Retracted == "" {
			t.Errorf("stale teamlessRetractedTables entry %s: no such registry table with a Retracted marker", table)
		}
	}
	if repositoryScoped == 0 || len(listed) != repositoryScoped {
		t.Fatalf("%d repository-scoped table(s) in the registry and %d listed: the census did not measure", repositoryScoped, len(listed))
	}
}
