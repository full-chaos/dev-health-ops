//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

// DO NOT MERGE. SR / S0 / S1 arms of CH-LIVE-1 (lane fcs-card1). Every id is synthetic.

const card1MetaOtherF0 = "f0f0f0f0-c4d1-4000-8000-000000000009"

var card1MetaTables = []string{"coverage_snapshots", "daily_metrics_touched_days", "git_pull_request_reviews", "git_pull_requests",
	"test_suite_results", "testops_coverage_metrics_daily", "testops_release_confidence", "testops_run_report_completeness",
	"testops_test_metrics_daily", "user_metrics_daily", "work_graph_issue_pr", "work_item_cycle_times",
	"work_item_team_attributions", "work_item_transitions", "work_items"}

// card1MetaPlant inserts one row of org into each table of the S0 list except those in skip. It returns the number of
// test_suite_results rows planted (0 or 1).
func card1MetaPlant(t *testing.T, h *card1CH, org string, skip ...string) {
	t.Helper()
	const repo = "11111111-c4d1-4000-8000-0000000000a1"
	inserts := map[string]string{
		"coverage_snapshots":              "(repo_id, run_id, snapshot_id, org_id, last_synced) VALUES ('%[2]s', 'run-a1', 'snap-a1', '%[1]s', '2026-08-05 10:00:00.000')",
		"daily_metrics_touched_days":      "(org_id, day, repo_id, kind, at) VALUES ('%[1]s', '2026-08-05', '%[2]s', 'touched', '2026-08-05 10:00:00.000')",
		"git_pull_request_reviews":        "(repo_id, number, review_id, reviewer, state, submitted_at, last_synced, org_id) VALUES ('%[2]s', 1, 'rev-a1', 'rev', 'APPROVED', '2026-08-07 10:00:00.000', '2026-08-08 10:00:00.000', '%[1]s')",
		"git_pull_requests":               "(repo_id, number, created_at, last_synced, org_id) VALUES ('%[2]s', 1, '2026-08-05 10:00:00.000', '2026-08-08 10:00:00.000', '%[1]s')",
		"test_suite_results":              "(repo_id, run_id, suite_id, suite_name, total_count, passed_count, failed_count, skipped_count, started_at, last_synced, org_id) VALUES ('%[2]s', 'run-a1', 'suite-a1', 'src/a.test.ts', 1, 1, 0, 0, '2026-08-05 09:00:00.000', '2026-08-05 10:00:00.000', '%[1]s')",
		"testops_coverage_metrics_daily":  "(repo_id, day, uncovered_files_count, coverage_regression_count, computed_at, org_id) VALUES ('%[2]s', '2026-08-05', 0, 0, '2026-08-05 10:00:00', '%[1]s')",
		"testops_release_confidence":      "(repo_id, day, confidence_score, pipeline_success_factor, test_pass_factor, coverage_factor, flake_penalty, regression_penalty, computed_at, org_id) VALUES ('%[2]s', '2026-08-05', 1, 1, 1, 1, 0, 0, '2026-08-05 10:00:00', '%[1]s')",
		"testops_run_report_completeness": "(org_id, repo_id, run_id, run_attempt, provider, complete, reasons, reports_expected, reports_admitted, last_synced, verdict_version) VALUES ('%[1]s', '%[2]s', 'run-a1', 1, 'gitlab_ci', 1, [], 1, 1, '2026-08-05 10:00:00.000', 1)",
		"testops_test_metrics_daily":      "(repo_id, day, total_cases, passed_count, failed_count, skipped_count, quarantined_count, pass_rate, failure_rate, total_suites, computed_at, org_id) VALUES ('%[2]s', '2026-08-05', 1, 1, 0, 0, 0, 1, 0, 1, '2026-08-05 10:00:00', '%[1]s')",
		"user_metrics_daily":              "(repo_id, day, author_email, computed_at, org_id) VALUES ('%[2]s', '2026-08-08', 'a1@example.invalid', '2026-08-08 10:00:00', '%[1]s')",
		"work_graph_issue_pr":             "(repo_id, work_item_id, pr_number, provenance, last_synced, org_id) VALUES ('%[2]s', 'wi-a1', 1, 'native', '2026-08-05 10:00:00.000', '%[1]s')",
		"work_item_cycle_times":           "(work_item_id, provider, day, created_at, computed_at, org_id) VALUES ('wi-a1', 'github', '2026-08-05', '2026-08-01 10:00:00', '2026-08-05 10:00:00', '%[1]s')",
		"work_item_team_attributions":     "(org_id, repo_id, work_item_id, provider, source, is_primary, confidence, evidence, computed_at) VALUES ('%[1]s', '%[2]s', 'wi-a1', 'github', 'repo_ownership', 1, 'high', 'tier=native', '2026-08-05 10:00:00.000')",
		"work_item_transitions":           "(repo_id, work_item_id, occurred_at, provider, from_status, to_status, from_status_raw, to_status_raw, actor, last_synced, org_id) VALUES ('%[2]s', 'wi-a1', '2026-08-05 10:00:00.000', 'github', 'todo', 'done', 'todo', 'done', 'a', '2026-08-05 10:00:00.000', '%[1]s')",
		"work_items":                      "(repo_id, work_item_id, provider, title, type, status, status_raw, created_at, updated_at, last_synced, org_id) VALUES ('%[2]s', 'wi-a1', 'github', 'a1', 'issue', 'todo', 'todo', '2026-08-01 10:00:00.000', '2026-08-05 10:00:00.000', '2026-08-05 10:00:00.000', '%[1]s')",
	}
	skipped := map[string]bool{}
	for _, table := range skip {
		skipped[table] = true
	}
	for _, table := range card1MetaTables {
		if skipped[table] {
			continue
		}
		body, ok := inserts[table]
		if !ok {
			t.Fatalf("no fixture for %s", table)
		}
		h.exec(t, fmt.Sprintf("INSERT INTO %s %s", table, fmt.Sprintf(body, org, repo)))
	}
}

func card1CHRowMeta(t *testing.T, h *card1CH) {
	t.Run("arm_PASS", func(t *testing.T) {
		h.truncate(t, card1MetaTables...)
		card1MetaPlant(t, h, card1Org)
		sr := h.run(t, "arm_PASS", "SR")
		h.want(t, "SR PASS", sr, 0, map[string]string{"replicas": "1", "hosts": "1"})
		s0 := h.run(t, "arm_PASS", "S0")
		if len(s0.rows) != len(card1MetaTables) {
			t.Fatalf("S0: %d rows, want %d", len(s0.rows), len(card1MetaTables))
		}
		for index, table := range card1MetaTables {
			h.want(t, "S0 PASS "+table, s0, index, map[string]string{"table_name": table, "hosts": "1", "table_rows": "1"})
			if got := s0.rows[index][3]; got == "0" {
				t.Errorf("S0 PASS %s: disk_bytes = 0, want > 0", table)
			}
		}
		s1 := h.run(t, "arm_PASS", "S1")
		h.want(t, "S1 PASS", s1, 0, map[string]string{"orgs": "1", "org_rows": "1"})
	})

	t.Run("arm_FAIL", func(t *testing.T) {
		// One table has no row: its S0 out row must read hosts 0 / table_rows 0 (the all-tables WANT can fail).
		h.truncate(t, card1MetaTables...)
		card1MetaPlant(t, h, card1Org, "work_items")
		s0 := h.run(t, "arm_FAIL", "S0")
		last := len(card1MetaTables) - 1
		h.want(t, "S0 FAIL work_items", s0, last, map[string]string{"table_name": "work_items", "hosts": "0", "table_rows": "0"})
		h.want(t, "S0 FAIL work_item_transitions", s0, last-1, map[string]string{"table_name": "work_item_transitions", "hosts": "1", "table_rows": "1"})
	})

	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		h.truncate(t, card1MetaTables...)
		s0 := h.run(t, "arm_NOT_EXERCISED", "S0")
		for index, table := range card1MetaTables {
			h.want(t, "S0 NOT_EXERCISED "+table, s0, index, map[string]string{"table_name": table, "hosts": "0", "table_rows": "0"})
		}
		s1 := h.run(t, "arm_NOT_EXERCISED", "S1")
		h.want(t, "S1 NOT_EXERCISED", s1, 0, map[string]string{"orgs": "0", "org_rows": "0"})
	})

	t.Run("mutant_org_prefix", func(t *testing.T) {
		// A second org whose id also starts with f0f0f0f0: orgs must read 2 (the ORG-1 WANT orgs = 1 can fail).
		h.truncate(t, "test_suite_results")
		card1MetaPlant(t, h, card1Org, card1MetaTablesExcept("test_suite_results")...)
		card1MetaPlantSuite(t, h, card1Org, "run-a1")
		card1MetaPlantSuite(t, h, card1MetaOtherF0, "run-a2")
		s1 := h.run(t, "mutant_org_prefix", "S1")
		h.want(t, "S1 mutant org prefix", s1, 0, map[string]string{"orgs": "2", "org_rows": "2"})
	})

	t.Run("mutant_other_org", func(t *testing.T) {
		// A row under card1Other (not the f0f0f0f0 prefix) must not count.
		h.truncate(t, "test_suite_results")
		card1MetaPlantSuite(t, h, card1Org, "run-a1")
		card1MetaPlantSuite(t, h, card1Other, "run-a3")
		s1 := h.run(t, "mutant_other_org", "S1")
		h.want(t, "S1 mutant other org", s1, 0, map[string]string{"orgs": "1", "org_rows": "1"})
	})

	t.Run("fire", func(t *testing.T) {
		h.fire(t, "S1", "> 9900000")
	})
}

func card1MetaTablesExcept(except string) []string {
	var out []string
	for _, table := range card1MetaTables {
		if table != except {
			out = append(out, table)
		}
	}
	return out
}

func card1MetaPlantSuite(t *testing.T, h *card1CH, org, run string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO test_suite_results (repo_id, run_id, suite_id, suite_name, total_count, passed_count, failed_count, skipped_count, last_synced, org_id) VALUES ('11111111-c4d1-4000-8000-0000000000a1', '%s', 'suite-a1', 'src/a.test.ts', 1, 1, 0, 0, '2026-08-05 10:00:00.000', '%s')", run, org))
}
