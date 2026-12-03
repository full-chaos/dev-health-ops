//go:build integration

package admin_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// clickHouseOrgTableKnownPythonOnlyStale is org_deletion.py's own
// migration-history staleness in _clickhouse_tables_from_migrations():
// every entry here is a table name Python's static regex still reports,
// with the reason it is stale. Team-lead's ruling (R356: no Python edit
// for this): the Go route's live system.columns discovery is the ground
// truth; this map is an ACCEPTANCE GATE naming today's exact, understood
// divergence, not a general allowance -- TestClickHouseOrgTableDiscoveryMatchesThePythonMigrationRegex
// below fails loud if the real divergence set ever stops matching this
// map exactly, in either direction.
var clickHouseOrgTableKnownPythonOnlyStale = map[string]string{
	"ci_daily_rollup":                  "migration 093 DROPs this table; the regex only sees migration 026's CREATE, never 093's DROP",
	"commit_daily_rollup":              "migration 093 DROPs this table; the regex only sees migration 026's CREATE, never 093's DROP",
	"deployment_daily_rollup":          "migration 093 DROPs this table; the regex only sees migration 026's/045's CREATE, never 093's DROP",
	"ai_attribution_new":               "migration 044's own shadow-swap temp table (EXCHANGE TABLES then DROP), gone by the end of that same migration",
	"statement":                        "a false positive: the regex matched literal prose inside migration 027's own module docstring, not real SQL",
	"investment_classifications_daily": "migration 120 DROPs this table; the regex only sees the CREATE of migration 007/024, never 120's DROP",
	"investment_metrics_daily":         "migration 120 DROPs this table; the regex only sees the CREATE of migration 007/024, never 120's DROP",
}

// TestClickHouseOrgTableDiscoveryMatchesThePythonMigrationRegex is CHAOS-6306
// approval condition 1: the Go org-deletion route discovers org_id-bearing
// ClickHouse tables LIVE from system.columns (admin.DiscoverClickHouseOrgTables
// -- the exact function orgDeletionPurgeClickHouse itself calls, never a
// second hand-authored copy), while org_deletion.py discovers the same set by
// statically regex-parsing the migration files
// (_clickhouse_tables_from_migrations). Team-lead's ruling (26): this is an
// accepted named divergence, proven by asserting the EXACT known-stale set
// above -- never a bare "they differ" warning, and never silently widening
// if the real set drifts from what is named here.
//
// This test needs a real, migrated ClickHouse (chmigrate, the migration
// chain `dho migrate clickhouse upgrade` applies); it is not gated on DEV_HEALTH_VENUE_ORACLES -- only -tags=integration,
// like every other container-backed test in this tree.
func TestClickHouseOrgTableDiscoveryMatchesThePythonMigrationRegex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start clickhouse: %v", err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	venueoracle.MigrateClickHouseGo(t, ctx, instance.URI)

	conn, err := clickhouse.Open(ctx, clickhouse.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatalf("open clickhouse: %v", err)
	}
	defer conn.Close()

	goTables, err := admin.DiscoverClickHouseOrgTables(ctx, conn)
	if err != nil {
		t.Fatalf("DiscoverClickHouseOrgTables: %v", err)
	}
	goSet := map[string]bool{}
	for _, table := range goTables {
		goSet[table.Name] = true
	}

	golden := venueoracle.OpenGolden(t, adminGolden("clickhouse_org_tables", t.Name(), "ddb6c013976cedeebecc72e77848a833a212f0ca614d716793d2fbfc20524935"))
	// org_deletion.py's table list, parsed from the pinned build's migration
	// files, frozen.
	answers := golden.Produce(t, []venueoracle.Request{venueoracle.ProgramRequest("clickhouse org tables", nil)})
	golden.Consumed(t, answers...)
	output := []byte(answers[0].Body)
	var pythonNames []string
	if err := json.Unmarshal(output, &pythonNames); err != nil {
		t.Fatalf("decode python output: %v\n%s", err, output)
	}
	pythonSet := map[string]bool{}
	for _, name := range pythonNames {
		pythonSet[name] = true
	}

	if len(goSet) == 0 || len(pythonSet) == 0 {
		t.Fatalf("empty discovered table set (go=%d python=%d) -- the migration chain likely did not apply", len(goSet), len(pythonSet))
	}

	// Every table Python has and Go does not must be named, with a reason,
	// in clickHouseOrgTableKnownPythonOnlyStale -- and every name in that
	// map must actually be reproduced, or the map itself has rotted.
	var unexplained []string
	seen := map[string]bool{}
	for name := range pythonSet {
		if goSet[name] {
			continue
		}
		seen[name] = true
		if _, known := clickHouseOrgTableKnownPythonOnlyStale[name]; !known {
			unexplained = append(unexplained, fmt.Sprintf("python has %q, go does not, and it is NOT in clickHouseOrgTableKnownPythonOnlyStale -- either a new staleness bug in org_deletion.py, or Go's live discovery just started missing a real table", name))
		}
	}
	for name := range clickHouseOrgTableKnownPythonOnlyStale {
		if !seen[name] {
			unexplained = append(unexplained, fmt.Sprintf("clickHouseOrgTableKnownPythonOnlyStale names %q, but python no longer reports it and go doesn't either -- the entry is stale, remove it", name))
		}
	}

	// Every table Go has and Python does not is a hard FAIL: Go's scope
	// must never silently widen beyond what this test has named and a
	// human has reviewed.
	// Python's list is frozen at the pinned build: a table a later migration
	// added is Go-only by construction and must be named, with its migration,
	// in clickHouseOrgTablesAfterThePythonFreeze; an entry nothing reproduces
	// has rotted.
	var goOnly []string
	for name := range goSet {
		if !pythonSet[name] {
			if _, named := clickHouseOrgTablesAfterThePythonFreeze[name]; !named {
				goOnly = append(goOnly, name)
			}
		}
	}
	for name := range clickHouseOrgTablesAfterThePythonFreeze {
		if !goSet[name] || pythonSet[name] {
			unexplained = append(unexplained, fmt.Sprintf("clickHouseOrgTablesAfterThePythonFreeze names %q, but it is not a Go-only table (go has it: %v, the frozen python list has it: %v) -- remove the entry", name, goSet[name], pythonSet[name]))
		}
	}
	sort.Strings(goOnly)

	if len(unexplained) > 0 || len(goOnly) > 0 {
		sort.Strings(unexplained)
		t.Fatalf("ClickHouse org-table discovery diverged from the accepted set:\nunexplained: %v\ngo-only (never accepted): %v", unexplained, goOnly)
	}
	golden.SkipDiff(t)
	golden.Finish(t)
}

// clickHouseOrgTablesDroppedAfterThePythonFreeze names each org-scoped ClickHouse table a migration
// dropped after adminPythonBuild, where org_deletion.py's list was frozen: table -> the migration that
// dropped it. The frozen Python body still names it; the Go body, which discovers tables live, cannot.
var clickHouseOrgTablesDroppedAfterThePythonFreeze = map[string]string{
	"investment_classifications_daily": "120_drop_retired_investment_daily_tables.sql",
	"investment_metrics_daily":         "120_drop_retired_investment_daily_tables.sql",
}

// clickHouseOrgTablesAfterThePythonFreeze names each org-scoped ClickHouse
// table a migration added after adminPythonBuild, where org_deletion.py's
// list was frozen: table -> the migration that added it.
var clickHouseOrgTablesAfterThePythonFreeze = map[string]string{
	// The first time a sync wrote each work item relation (CHAOS-8574). It
	// is keyed by org_id and filled by a materialized view from
	// work_item_dependencies, so an organization's rows in it must go when
	// the organization is deleted, like the relations themselves.
	"work_item_dependency_first_seen": "102_work_item_dependency_first_seen.sql",
	// The latest time a pass that reads an item's relations wrote the item
	// (CHAOS-8578). Keyed by org_id and filled by a materialized view from
	// work_items, so an organization's rows in it go with its work items.
	"work_item_relations_read": "103_work_item_relation_writer_and_read.sql",
	// The latest blocked duration snapshot for each work item (CHAOS-8489).
	// It is keyed by org_id and the daily worker writes it directly, so an
	// organization's evidence rows must go when the organization is deleted.
	"work_item_blocked_durations_daily": "104_work_item_blocked_durations.sql",
	// The ClickHouse record of the daily run state (CHAOS-8710). Keyed by
	// org_id and written by the daily worker, so an organization's marker rows
	// must go when the organization is deleted.
	"daily_metrics_run_marker": "105_daily_metrics_run_marker.sql",
	// The record of the days that stored raw rows touched (CHAOS-8813). Keyed
	// by org_id and written by the post-sync fan-out, so an organization's
	// events must go when the organization is deleted.
	"daily_metrics_touched_days": "108_daily_metrics_touched_days.sql",
	// The shadow categorization results (CHAOS-8868). Keyed by org_id and
	// written by the investment worker, so an organization's shadow rows must go
	// when the organization is deleted.
	"work_unit_investment_shadow": "109_work_unit_investment_shadow.sql",
	// One row for each HTTP attempt of a categorization call (CHAOS-8868). Keyed
	// by org_id and written by the investment worker, so an organization's
	// attempt rows must go when the organization is deleted.
	"llm_categorization_attempts": "110_llm_categorization_attempts.sql",
	// The daily completions by repository and team (CHAOS-9264). Keyed by org_id and
	// written by the daily job, so an organization's rows must go when the
	// organization is deleted.
	"work_item_completion_daily": "119_work_item_completion_daily.sql",
	// Whether each work-item provider tracks story points and bugs
	// (CHAOS-8895). Keyed by org_id and written by the daily metrics job, so an
	// organization's rows must go when the organization is deleted.
	"work_item_measure_capability": "111_work_item_measure_capability.sql",
	// The daily change-failure counts of each repository (CHAOS-8981). Keyed
	// by org_id and written by the daily metrics job, so an organization's rows
	// must go when the organization is deleted.
	"repo_change_failure_daily": "112_change_failure_rate_incident_basis.sql",
	// The issue size of each work unit (CHAOS-9619). Keyed by org_id and
	// written by the investment worker, so an organization's rows must go when
	// the organization is deleted.
	"work_unit_issue_size": "130_work_unit_issue_size.sql",
	// Every change of each project -> team ownership group, and the latest row
	// of each group (CHAOS-6347). Keyed by org_id and filled by a refreshable
	// view from projects, teams and team_project_ownership, so an
	// organization's group rows must go when the organization is deleted.
	"project_team_ownership_groups_log":     "147_project_team_ownership_groups.sql",
	"project_team_ownership_groups_current": "147_project_team_ownership_groups.sql",
	// The per-run report completeness of each run attempt (CHAOS-13826). Keyed by org_id and written by the tests sync, so an
	// organization's rows must go when the organization is deleted.
	"testops_run_report_completeness": "153_testops_run_report_completeness.sql",
	// The input evidence of each derived repo ownership claim (CHAOS-9349). Keyed by org_id and written by the repo
	// ownership derivation, so an organization's rows must go when the organization is deleted.
	"team_repo_ownership_evidence": "167_team_repo_ownership_evidence.sql",
	// The kept groups of git_pull_requests and deployments (CHAOS-6014). Keyed by org_id and fed by a view from each base
	// table, so an organization's rows must go when the organization is deleted.
	"git_pull_request_kept": "166_stored_version_kept_groups.sql",
	"deployment_kept":       "166_stored_version_kept_groups.sql",
	// The first time a sync wrote each issue <-> pull request link (CHAOS-9333). Keyed by org_id and fed by a view from
	// work_graph_issue_pr, so an organization's rows must go when the organization is deleted.
	"work_graph_issue_pr_first_seen": "175_work_graph_issue_pr_first_seen.sql",
	// The time a sync last read one kind of an item's provider-attached links in full (CHAOS-14835). Keyed by org_id and
	// written by the Jira work-items sync, so an organization's markers must go when the organization is deleted.
	"work_item_link_reads": "177_work_item_link_reads.sql",
}
