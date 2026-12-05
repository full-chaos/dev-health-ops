//go:build integration

package adminops

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// `admin orgs delete` is compared with the real Python verb on real PostgreSQL
// and ClickHouse: per scenario, the exit code, the printed plan and the rows
// each organization has left in every table.

const (
	targetOrg  = "aaaaaaaa-0000-4000-8000-00000000000a"
	controlOrg = "bbbbbbbb-0000-4000-8000-00000000000b"
)

type deleteScenario struct {
	name string
	args []string
	// clickhouse points the verb at the ClickHouse container.
	clickhouse bool
	// pagerduty seeds a PagerDuty OAuth credential for the target org.
	pagerduty bool
}

var deleteScenarios = []deleteScenario{
	{name: "dry run, no ClickHouse", args: []string{"orgs", "delete", "--org-id", targetOrg, "--dry-run"}},
	{name: "real delete, no ClickHouse", args: []string{"orgs", "delete", "--org-id", targetOrg}},
	{name: "unknown organization", args: []string{"orgs", "delete", "--org-id", "cccccccc-0000-4000-8000-00000000000c"}},
	{name: "id in braces and capitals", args: []string{"orgs", "delete", "--org-id", "{AAAAAAAA-0000-4000-8000-00000000000A}", "--dry-run"}},
	{name: "id without hyphens", args: []string{"orgs", "delete", "--org-id", strings.ReplaceAll(targetOrg, "-", "")}},
	{name: "malformed id", args: []string{"orgs", "delete", "--org-id", "not-a-uuid"}},
	{name: "no id", args: []string{"orgs", "delete"}},
	{name: "PagerDuty grant without configuration", args: []string{"orgs", "delete", "--org-id", targetOrg}, pagerduty: true},
	{name: "PagerDuty grant, dry run", args: []string{"orgs", "delete", "--org-id", targetOrg, "--dry-run"}, pagerduty: true},
	{name: "dry run, ClickHouse", args: []string{"orgs", "delete", "--org-id", targetOrg, "--dry-run"}, clickhouse: true},
	{name: "real delete, ClickHouse", args: []string{"orgs", "delete", "--org-id", targetOrg}, clickhouse: true},
	{name: "unknown organization, ClickHouse", args: []string{"orgs", "delete", "--org-id", "cccccccc-0000-4000-8000-00000000000c"}, clickhouse: true},
}

type deleteResult struct {
	Name   string `json:"name"`
	Exit   int    `json:"exit"`
	Stdout string `json:"stdout"`
	State  string `json:"state"`
	// seeded is the rows before the verb ran.
	seeded string
}

// refusedWithoutClickHouse names the scenarios with a valid organization id and
// no ClickHouse: the Python verb skipped the ClickHouse purge with a warning and
// deleted the Postgres rows; the Go verb refuses before it touches anything
// (exit 1, the refusal line, every row left).
var refusedWithoutClickHouse = map[string]bool{
	"dry run, no ClickHouse":                true,
	"real delete, no ClickHouse":            true,
	"unknown organization":                  true,
	"id in braces and capitals":             true,
	"id without hyphens":                    true,
	"PagerDuty grant without configuration": true,
	"PagerDuty grant, dry run":              true,
}

var timestampLine = regexp.MustCompile(`"timestamp": "[^"]*"`)

// staleWarning is org_deletion.py's own migration-history staleness (five tables
// its migration-file regex still names): the accepted, separately proven
// divergence of the deletion route (TestClickHouseOrgTableDiscoveryMatchesThePythonMigrationRegex).
var staleWarning = regexp.MustCompile(`^ClickHouse table (ci_daily_rollup|commit_daily_rollup|deployment_daily_rollup|ai_attribution_new|statement) missing or has no org_id column; skipped\.$`)

// normalize masks the timestamp and, for a ClickHouse scenario, removes the
// five stale-table warnings from a parsed plan before it is written back in
// Python's layout.
func normalize(t *testing.T, stdout string, clickhouse bool) string {
	t.Helper()
	stdout = timestampLine.ReplaceAllString(stdout, `"timestamp": "<time>"`)
	if !clickhouse || !strings.HasPrefix(stdout, "{") {
		return stdout
	}
	var plan map[string]any
	if err := json.Unmarshal([]byte(stdout), &plan); err != nil {
		t.Fatalf("plan is not JSON: %v\n%s", err, stdout)
	}
	var kept []any
	for _, item := range plan["warnings"].([]any) {
		if !staleWarning.MatchString(item.(string)) {
			kept = append(kept, item)
		}
	}
	if kept == nil {
		kept = []any{}
	}
	plan["warnings"] = kept
	// A table a migration added after the Python freeze is in the Go plan
	// (the Go verb discovers org tables live) and cannot be in the frozen
	// Python plan. It is taken out of the plan before the comparison.
	// goDelete checks that each named table really is in the Go plan, so an
	// entry cannot outlive its table.
	if tables := planClickHouseTables(plan); tables != nil {
		for table := range orgDeleteTablesAfterThePythonFreeze {
			delete(tables, table)
		}
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(plan); err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(out.String(), "\n") + "\n"
}

// orgDeleteTablesAfterThePythonFreeze names each org-scoped ClickHouse table
// a migration added after adminPythonBuild, where the frozen Python plan
// was recorded: table -> the migration that added it. The same tables are
// named in internal/apiservice/admin's clickHouseOrgTablesAfterThePythonFreeze.
var orgDeleteTablesAfterThePythonFreeze = map[string]string{
	"work_item_dependency_first_seen":       "102_work_item_dependency_first_seen.sql",    // CHAOS-8574
	"work_item_relations_read":              "103_work_item_relation_writer_and_read.sql", // CHAOS-8578
	"work_item_blocked_durations_daily":     "104_work_item_blocked_durations.sql",        // CHAOS-8489
	"daily_metrics_run_marker":              "105_daily_metrics_run_marker.sql",           // CHAOS-8710
	"daily_metrics_touched_days":            "108_daily_metrics_touched_days.sql",         // CHAOS-8813
	"work_unit_investment_shadow":           "109_work_unit_investment_shadow.sql",        // CHAOS-8868
	"llm_categorization_attempts":           "110_llm_categorization_attempts.sql",        // CHAOS-8868
	"work_item_completion_daily":            "119_work_item_completion_daily.sql",         // CHAOS-9264
	"work_item_measure_capability":          "111_work_item_measure_capability.sql",       // CHAOS-8895
	"repo_change_failure_daily":             "112_change_failure_rate_incident_basis.sql", // CHAOS-8981
	"work_unit_issue_size":                  "130_work_unit_issue_size.sql",               // CHAOS-9807
	"project_team_ownership_groups_log":     "147_project_team_ownership_groups.sql",      // CHAOS-6347
	"project_team_ownership_groups_current": "147_project_team_ownership_groups.sql",      // CHAOS-6347
	"testops_run_report_completeness":       "153_testops_run_report_completeness.sql",    // CHAOS-13826
	"team_repo_ownership_evidence":          "167_team_repo_ownership_evidence.sql",       // CHAOS-9349
	"git_pull_request_kept":                 "166_stored_version_kept_groups.sql",         // CHAOS-6014
	"deployment_kept":                       "166_stored_version_kept_groups.sql",         // CHAOS-6014
	"work_graph_issue_pr_first_seen":        "175_work_graph_issue_pr_first_seen.sql",     // CHAOS-9333
	"work_item_link_reads":                  "177_work_item_link_reads.sql",               // CHAOS-14835
}

// orgDeletePostgresTablesAfterThePythonFreeze names each PostgreSQL org-scoped table column a migration added
// after adminPythonBuild, where the frozen row state was recorded: "table.column" -> the migration that added
// it. The frozen state cannot hold it, so it is left out of the Go side before the comparison; the rows of
// such a table are proven by their own test (TestOrgsDeleteRemovesTheOrgActivityRowOfTheDeletedOrganization).
var orgDeletePostgresTablesAfterThePythonFreeze = map[string]string{
	"org_activity.org_id":              "0162_add_org_activity.sql",
	"sync_run_cancel_requests.org_id":  "0169_add_sync_run_cancel_requests.sql",
	"organization_tier_intents.org_id": "0176_add_organization_tier_intents.sql",
}

// orgDeleteTablesDroppedAfterThePythonFreeze names each ClickHouse table a migration dropped after
// adminPythonBuild, where the frozen Python plan was recorded: table -> the migration that dropped it.
// The frozen plan and the frozen row state still hold them; the Go plan, which discovers tables live,
// cannot. They are taken out of the frozen side before the comparison.
var orgDeleteTablesDroppedAfterThePythonFreeze = map[string]string{
	"investment_classifications_daily": "120_drop_retired_investment_daily_tables.sql", // CHAOS-9302
	"investment_metrics_daily":         "120_drop_retired_investment_daily_tables.sql", // CHAOS-9302
}

// withoutDroppedTables removes the dropped tables from a frozen result: the plan's clickhouse.tables
// (rewritten in Python's layout, as normalize does) and the row state's clickhouse counts.
func withoutDroppedTables(t *testing.T, item deleteResult) deleteResult {
	t.Helper()
	if strings.HasPrefix(item.Stdout, "{") {
		var plan map[string]any
		if err := json.Unmarshal([]byte(item.Stdout), &plan); err != nil {
			t.Fatalf("frozen plan is not JSON: %v", err)
		}
		if tables := planClickHouseTables(plan); tables != nil {
			changed := false
			for table := range orgDeleteTablesDroppedAfterThePythonFreeze {
				if _, ok := tables[table]; ok {
					delete(tables, table)
					changed = true
				}
			}
			if changed {
				var out bytes.Buffer
				encoder := json.NewEncoder(&out)
				encoder.SetEscapeHTML(false)
				encoder.SetIndent("", "  ")
				if err := encoder.Encode(plan); err != nil {
					t.Fatal(err)
				}
				item.Stdout = strings.TrimSuffix(out.String(), "\n") + "\n"
			}
		}
	}
	var state map[string]any
	if err := json.Unmarshal([]byte(item.State), &state); err == nil {
		if counts, ok := state["clickhouse"].(map[string]any); ok {
			changed := false
			for table := range orgDeleteTablesDroppedAfterThePythonFreeze {
				if _, present := counts[table]; present {
					delete(counts, table)
					changed = true
				}
			}
			if changed {
				raw, err := json.Marshal(state)
				if err != nil {
					t.Fatal(err)
				}
				item.State = string(raw)
			}
		}
	}
	return item
}

// planClickHouseTables returns the table -> row count map of a delete
// plan's ClickHouse part, or nil when the plan has none.
func planClickHouseTables(plan map[string]any) map[string]any {
	clickhouse, ok := plan["clickhouse"].(map[string]any)
	if !ok {
		return nil
	}
	tables, _ := clickhouse["tables"].(map[string]any)
	return tables
}

// assertTablesAfterTheFreezeArePlanned fails when the Go plan lists
// ClickHouse tables and one of orgDeleteTablesAfterThePythonFreeze is not
// among them: the Go verb must plan (and so delete) every org table, and an
// entry for a table the plan no longer holds has rotted.
func assertTablesAfterTheFreezeArePlanned(t *testing.T, scenario string, stdout string) {
	t.Helper()
	if !strings.HasPrefix(stdout, "{") {
		return
	}
	var plan map[string]any
	if err := json.Unmarshal([]byte(stdout), &plan); err != nil {
		return
	}
	tables := planClickHouseTables(plan)
	if tables == nil {
		return
	}
	for table, migration := range orgDeleteTablesAfterThePythonFreeze {
		if _, planned := tables[table]; !planned {
			t.Errorf("%s: the Go plan does not list %s (migration %s): the verb would leave an organization's rows there, or the entry in orgDeleteTablesAfterThePythonFreeze has rotted", scenario, table, migration)
		}
	}
}

// pgSeed makes the target and the control organization the same rows.
func (db *database) seedOrganizations(t *testing.T, pagerduty bool) {
	t.Helper()
	if _, err := db.conn.Exec(context.Background(), "SET session_replication_role = replica"); err != nil {
		t.Fatal(err)
	}
	db.reset(t)
	if _, err := db.conn.Exec(context.Background(), "TRUNCATE scheduled_jobs, job_runs, settings, integration_credentials, sso_providers, dev_conversations, provider_oauth_credentials, provider_oauth_revocations CASCADE"); err != nil {
		t.Fatal(err)
	}
	for index, org := range []string{targetOrg, controlOrg} {
		db.insertRow(t, "organizations", map[string]string{"id": quote(org) + "::uuid", "slug": quote(fmt.Sprintf("org-%d", index)), "name": quote("Org"), "tier": quote("community"), "managed_by": quote("stripe"), "is_active": "true"})
		for round := 0; round < 2; round++ {
			job := uuid.NewString()
			db.insertRow(t, "scheduled_jobs", map[string]string{"id": quote(job) + "::uuid", "org_id": quote(org), "name": quote(job), "status": "0", "is_running": "true", "next_run_at": "now()"})
			db.insertRow(t, "job_runs", map[string]string{"job_id": quote(job) + "::uuid"})
		}
		db.insertRow(t, "settings", map[string]string{"org_id": quote(org), "is_encrypted": "true"})
		db.insertRow(t, "integration_credentials", map[string]string{"org_id": quote(org)})
		db.insertRow(t, "sso_providers", map[string]string{"org_id": quote(org) + "::uuid", "encrypted_secrets": quote(`{"k": "v"}`)})
		db.insertRow(t, "memberships", map[string]string{"org_id": quote(org) + "::uuid"})
		db.insertRow(t, "dev_conversations", map[string]string{"org_id": quote(org) + "::uuid"})
	}
	if pagerduty {
		db.insertRow(t, "provider_oauth_credentials", map[string]string{"org_id": quote(targetOrg), "provider": quote("pagerduty"), "token_encrypted": quote("not-a-token")})
	}
}

// insertRow is insert() of the users test's sibling helper: the named columns,
// every other NOT NULL column without a default filled neutrally.
func (db *database) insertRow(t *testing.T, table string, values map[string]string) {
	t.Helper()
	ctx := context.Background()
	rows, err := db.conn.Query(ctx, `SELECT column_name, data_type, is_nullable = 'YES', column_default IS NOT NULL, is_identity = 'YES' OR is_generated = 'ALWAYS'
FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1 ORDER BY ordinal_position`, table)
	if err != nil {
		t.Fatal(err)
	}
	var names, expressions []string
	seen := map[string]bool{}
	for rows.Next() {
		var name, dataType string
		var nullable, hasDefault, generated bool
		if err := rows.Scan(&name, &dataType, &nullable, &hasDefault, &generated); err != nil {
			t.Fatal(err)
		}
		seen[name] = true
		if generated {
			continue
		}
		if expression, ok := values[name]; ok {
			names, expressions = append(names, name), append(expressions, expression)
		} else if !nullable && !hasDefault {
			db.seq++
			names = append(names, name)
			expressions = append(expressions, neutral(dataType, fmt.Sprintf("00000000-0000-4000-8000-%012d", db.seq)))
		}
	}
	rows.Close()
	for name := range values {
		if !seen[name] {
			t.Fatalf("%s has no column %s", table, name)
		}
	}
	statement := fmt.Sprintf("INSERT INTO public.%s (%s) VALUES (%s)", table, strings.Join(names, ", "), strings.Join(expressions, ", "))
	if _, err := db.conn.Exec(ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func neutral(dataType, id string) string {
	switch dataType {
	case "uuid":
		return "'" + id + "'::uuid"
	case "text", "character varying", "character":
		return "'x'"
	case "timestamp with time zone", "timestamp without time zone":
		//ttlclock:allow never reaches a TTL table: Postgres neutral() value for the date columns of the org rows; the ClickHouse reseed writes only git_blame and backfill_log, stamped with now64()/today() tables=llm_categorization_attempts,work_unit_investment_shadow
		return "'2000-01-01 00:00:00+00'"
	case "integer", "bigint", "smallint", "numeric", "double precision", "real":
		return "0"
	case "boolean":
		return "false"
	case "json", "jsonb", "ARRAY":
		return "'{}'"
	case "date":
		//ttlclock:allow never reaches a TTL table: Postgres neutral() value for the date columns of the org rows; the ClickHouse reseed writes only git_blame and backfill_log, stamped with now64()/today() tables=llm_categorization_attempts,work_unit_investment_shadow
		return "'2000-01-01'"
	}
	return "NULL"
}

// orgRowState is, for every public table with an org column, the rows each
// organization has, plus the scheduled jobs' own state.
func (db *database) orgRowState(t *testing.T) map[string]any {
	t.Helper()
	ctx := context.Background()
	rows, err := db.conn.Query(ctx, `SELECT table_name, column_name FROM information_schema.columns
WHERE table_schema = 'public' AND column_name IN ('org_id', 'target_org_id') AND table_name IN (SELECT table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE') ORDER BY 1, 2`)
	if err != nil {
		t.Fatal(err)
	}
	type tc struct{ table, column string }
	var columns []tc
	for rows.Next() {
		var c tc
		if err := rows.Scan(&c.table, &c.column); err != nil {
			t.Fatal(err)
		}
		columns = append(columns, c)
	}
	rows.Close()
	state := map[string]any{}
	for _, c := range columns {
		counts, err := db.conn.Query(ctx, fmt.Sprintf("SELECT %s::text, count(*) FROM %s GROUP BY 1 ORDER BY 1", c.column, c.table))
		if err != nil {
			t.Fatal(err)
		}
		perOrg := map[string]int64{}
		for counts.Next() {
			var org *string
			var n int64
			if err := counts.Scan(&org, &n); err != nil {
				t.Fatal(err)
			}
			key := "<null>"
			if org != nil {
				key = *org
			}
			perOrg[key] = n
		}
		counts.Close()
		state[c.table+"."+c.column] = perOrg
	}
	var organizations []string
	orgRows, err := db.conn.Query(ctx, "SELECT id::text FROM organizations ORDER BY 1")
	if err != nil {
		t.Fatal(err)
	}
	for orgRows.Next() {
		var id string
		_ = orgRows.Scan(&id)
		organizations = append(organizations, id)
	}
	orgRows.Close()
	state["organizations"] = organizations
	var jobRuns int64
	_ = db.conn.QueryRow(ctx, "SELECT count(*) FROM job_runs").Scan(&jobRuns)
	state["job_runs"] = jobRuns
	jobs, err := db.conn.Query(ctx, "SELECT org_id, status, is_running, next_run_at IS NULL FROM scheduled_jobs ORDER BY org_id, id")
	if err != nil {
		t.Fatal(err)
	}
	var jobStates []string
	for jobs.Next() {
		var org string
		var status int
		var running, noNext bool
		_ = jobs.Scan(&org, &status, &running, &noNext)
		jobStates = append(jobStates, fmt.Sprintf("%s/%d/%v/%v", org, status, running, noNext))
	}
	jobs.Close()
	state["scheduled_jobs"] = jobStates
	return state
}

func TestOrgsDeleteCommandLineRefusals(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runOrgsDelete(context.Background(), cli.Env{Args: nil, Stdout: &stdout, Stderr: &stderr, Lookup: func(string) (string, bool) { return "", false }})
	if code != cli.ExitUsage || stdout.Len() != 0 {
		t.Fatalf("no --org-id: exit %d, stdout %q", code, stdout.String())
	}
}

func runDeleteScenarios(t *testing.T) []deleteResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	t.Cleanup(cancel)
	db := startDatabase(t)
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start clickhouse: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	chschema.Apply(ctx, t, instance)
	conn, err := clickhouse.Open(ctx, clickhouse.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	fixture := &chFixture{nativeURI: instance.URI, exec: func(sql string, args ...any) {
		t.Helper()
		if err := conn.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("clickhouse: %v\n%s", err, sql)
		}
	}, counts: func() map[string]map[string]uint64 {
		t.Helper()
		tables, err := admin.DiscoverClickHouseOrgTables(ctx, conn)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]map[string]uint64{}
		for _, table := range tables {
			condition := "toString(org_id)"
			rows, err := conn.Query(ctx, fmt.Sprintf("SELECT %s, count() FROM `%s` GROUP BY 1 ORDER BY 1", condition, table.Name))
			if err != nil {
				t.Fatal(err)
			}
			perOrg := map[string]uint64{}
			for rows.Next() {
				var org string
				var n uint64
				if err := rows.Scan(&org, &n); err != nil {
					t.Fatal(err)
				}
				perOrg[org] = n
			}
			rows.Close()
			if len(perOrg) > 0 {
				out[table.Name] = perOrg
			}
		}
		return out
	}}
	var results []deleteResult
	for _, scenario := range deleteScenarios {
		db.seedOrganizations(t, scenario.pagerduty)
		fixture.reseed()
		seeded := snapshot(t, db, fixture, scenario)
		result := goDelete(t, db, fixture, scenario)
		result.seeded = seeded
		results = append(results, result)
	}
	return results
}

type chFixture struct {
	nativeURI string
	exec      func(string, ...any)
	counts    func() map[string]map[string]uint64
}

func (f *chFixture) reseed() {
	f.exec("TRUNCATE TABLE git_blame")
	f.exec("TRUNCATE TABLE git_blame_dirty_paths")
	f.exec("TRUNCATE TABLE backfill_log")
	for _, org := range []string{targetOrg, controlOrg} {
		f.exec(`INSERT INTO git_blame (org_id, repo_id, path, line_no, author_email, last_synced) VALUES (?, ?, 'main.go', 1, 'a@example.com', now64(3,'UTC'))`, org, uuid.New())
		f.exec(`INSERT INTO backfill_log (job_id, org_id, chunk_index, chunk_since, chunk_before, provider, items_synced, duration_ms, status) VALUES (?, ?, 0, today(), today(), 'github', 1, 1, 'complete')`, uuid.NewString(), org)
	}
}

func snapshot(t *testing.T, db *database, fixture *chFixture, scenario deleteScenario) string {
	t.Helper()
	postgres := db.orgRowState(t)
	for key := range orgDeletePostgresTablesAfterThePythonFreeze {
		if _, ok := postgres[key]; !ok {
			t.Fatalf("the migrated schema has no %s: the orgDeletePostgresTablesAfterThePythonFreeze entry has rotted", key)
		}
		delete(postgres, key)
	}
	state := map[string]any{"postgres": postgres}
	if scenario.clickhouse {
		state["clickhouse"] = fixture.counts()
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func deleteEnv(fixture *chFixture, scenario deleteScenario) map[string]string {
	env := map[string]string{}
	if scenario.clickhouse {
		env["CLICKHOUSE_URI"] = fixture.nativeURI
	}
	return env
}

func goDelete(t *testing.T, db *database, fixture *chFixture, scenario deleteScenario) deleteResult {
	code, stdout := goVerbEnv(t, db, deleteEnv(fixture, scenario), scenario.args)
	if scenario.clickhouse {
		assertTablesAfterTheFreezeArePlanned(t, scenario.name, stdout)
	}
	return deleteResult{Name: scenario.name, Exit: code, Stdout: normalize(t, stdout, scenario.clickhouse), State: snapshot(t, db, fixture, scenario)}
}

func compareDeletes(t *testing.T, got, want []deleteResult, wantName string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d scenarios, %s has %d", len(got), wantName, len(want))
	}
	for index := range got {
		g, w := got[index], want[index]
		if g.Exit != w.Exit {
			t.Errorf("%s: exit %d, %s exit %d", g.Name, g.Exit, wantName, w.Exit)
		}
		if g.Stdout != w.Stdout {
			t.Errorf("%s: stdout\n%s\n%s stdout\n%s", g.Name, g.Stdout, wantName, w.Stdout)
		}
		if g.State != w.State {
			t.Errorf("%s: rows\n%s\n%s rows\n%s", g.Name, g.State, wantName, w.State)
		}
	}
}

// TestOrgsDeleteMatchesTheFrozenPythonOutput runs every scenario and compares it (exit, the printed plan,
// the rows each organization has left in every PostgreSQL and ClickHouse table) with what the REAL
// `dev-hops admin orgs delete` did. The answers were executed once on adminPythonBuild and are frozen in
// testdata/golden/orgdelete.json; the scenarios are part of the
// golden's key.
func TestOrgsDeleteMatchesTheFrozenPythonOutput(t *testing.T) {
	golden := adminGolden(t, "orgdelete", "5eb3d3e548001aaae68d3902649700cf126e9c82ebce7cf01b813e63d1fd6d4c")
	script := make([]map[string]any, len(deleteScenarios))
	for index, s := range deleteScenarios {
		script[index] = map[string]any{"name": s.name, "args": s.args, "clickhouse": s.clickhouse, "pagerduty": s.pagerduty}
	}
	input, err := json.Marshal(script)
	if err != nil {
		t.Fatal(err)
	}
	raw := adminProduce(t, golden, "orgs delete scenarios", input)
	var frozen []deleteResult
	if err := json.Unmarshal(raw, &frozen); err != nil {
		t.Fatal(err)
	}
	for table := range orgDeleteTablesDroppedAfterThePythonFreeze {
		if !strings.Contains(string(raw), table) {
			t.Fatalf("the frozen output does not hold %s: the orgDeleteTablesDroppedAfterThePythonFreeze entry has rotted", table)
		}
	}
	for index := range frozen {
		frozen[index] = withoutDroppedTables(t, frozen[index])
	}
	got := runDeleteScenarios(t)
	want := append([]deleteResult(nil), frozen...)
	refused := 0
	for index, s := range deleteScenarios {
		if !refusedWithoutClickHouse[s.name] {
			continue
		}
		if s.clickhouse {
			t.Fatalf("%s points the verb at ClickHouse: it is no refusedWithoutClickHouse scenario", s.name)
		}
		want[index] = deleteResult{Name: s.name, Exit: cli.ExitFailure, Stdout: orgDeleteRefusedLine, State: got[index].seeded}
		refused++
	}
	if refused != len(refusedWithoutClickHouse) {
		t.Fatalf("%d of %d refusedWithoutClickHouse names are scenarios", refused, len(refusedWithoutClickHouse))
	}
	compareDeletes(t, got, want, "frozen Python (no-ClickHouse scenarios: the refusal)")
	// A golden in which nothing was deleted passes for any implementation.
	deleted := 0
	for _, item := range frozen {
		if item.Exit == 0 && strings.Contains(item.Stdout, `"dry_run": false`) && !strings.Contains(item.Stdout, `"total": 0,`) {
			deleted++
		}
	}
	if deleted < 2 {
		t.Fatalf("the golden has %d real deletions that removed rows: it measures too little", deleted)
	}
	golden.SkipDiff(t)
	golden.Finish(t)
}

func quote(text string) string { return "'" + strings.ReplaceAll(text, "'", "''") + "'" }

// A deleted organization leaves no org_activity row: the table is not in the frozen Python plan, so the
// deletion reaches it through the foreign key to organizations (ON DELETE CASCADE). The control organization
// keeps its row, and a dry run removes nothing.
func TestOrgsDeleteRemovesTheOrgActivityRowOfTheDeletedOrganization(t *testing.T) {
	db := startDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start clickhouse: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	chschema.Apply(ctx, t, instance)
	clickhouseEnv := map[string]string{"CLICKHOUSE_URI": instance.URI}
	db.seedOrganizations(t, false)
	for _, org := range []string{targetOrg, controlOrg} {
		db.insertRow(t, "org_activity", map[string]string{"org_id": quote(org) + "::uuid", "has_data": "true", "refreshed_at": "now()"})
	}
	count := func(org string) int {
		t.Helper()
		var n int
		if err := db.conn.QueryRow(context.Background(), "SELECT count(*) FROM org_activity WHERE org_id = $1::uuid", org).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if code, out := goVerbEnv(t, db, clickhouseEnv, []string{"orgs", "delete", "--org-id", targetOrg, "--dry-run"}); code != 0 {
		t.Fatalf("dry run: exit %d: %s", code, out)
	}
	if count(targetOrg) != 1 || count(controlOrg) != 1 {
		t.Fatalf("a dry run changed org_activity: target %d, control %d", count(targetOrg), count(controlOrg))
	}
	if code, out := goVerbEnv(t, db, clickhouseEnv, []string{"orgs", "delete", "--org-id", targetOrg}); code != 0 {
		t.Fatalf("delete: exit %d: %s", code, out)
	}
	if count(targetOrg) != 0 || count(controlOrg) != 1 {
		t.Fatalf("after the delete org_activity has target %d, control %d rows, want 0 and 1", count(targetOrg), count(controlOrg))
	}
}

// A deleted organization leaves no admin cancel request (CHAOS-10014): the table is not in the frozen Python plan,
// so the deletion reaches it through the foreign key to organizations (ON DELETE CASCADE). The control
// organization keeps its request, and a dry run removes nothing.
func TestOrgsDeleteRemovesTheSyncRunCancelRequestsOfTheDeletedOrganization(t *testing.T) {
	db := startDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start clickhouse: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	chschema.Apply(ctx, t, instance)
	clickhouseEnv := map[string]string{"CLICKHOUSE_URI": instance.URI}
	db.seedOrganizations(t, false)
	for _, org := range []string{targetOrg, controlOrg} {
		db.insertRow(t, "sync_run_cancel_requests", map[string]string{
			"id": "gen_random_uuid()", "org_id": quote(org) + "::uuid", "sync_run_id": "gen_random_uuid()", "requested_at": "now()",
		})
	}
	count := func(org string) int {
		t.Helper()
		var n int
		if err := db.conn.QueryRow(context.Background(), "SELECT count(*) FROM sync_run_cancel_requests WHERE org_id = $1::uuid", org).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if code, out := goVerbEnv(t, db, clickhouseEnv, []string{"orgs", "delete", "--org-id", targetOrg, "--dry-run"}); code != 0 {
		t.Fatalf("dry run: exit %d: %s", code, out)
	}
	if count(targetOrg) != 1 || count(controlOrg) != 1 {
		t.Fatalf("a dry run changed sync_run_cancel_requests: target %d, control %d", count(targetOrg), count(controlOrg))
	}
	if code, out := goVerbEnv(t, db, clickhouseEnv, []string{"orgs", "delete", "--org-id", targetOrg}); code != 0 {
		t.Fatalf("delete: exit %d: %s", code, out)
	}
	if count(targetOrg) != 0 || count(controlOrg) != 1 {
		t.Fatalf("after the delete sync_run_cancel_requests has target %d, control %d rows, want 0 and 1", count(targetOrg), count(controlOrg))
	}
}
