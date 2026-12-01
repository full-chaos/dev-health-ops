//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

const (
	card1CovRepo = "11111111-c4d1-4000-8000-0000000000a1"
	card1CovPost = "2026-08-01 10:00:00.000"
	card1CovPre  = "2026-06-01 10:00:00.000"
)

var card1CovTables = []string{"coverage_snapshots", "testops_coverage_metrics_daily", "work_items"}

func card1CovSnap(t *testing.T, h *card1CH, org, id, format, lt, lc, bt, bc, ts string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO coverage_snapshots (repo_id, run_id, snapshot_id, report_format, lines_total, lines_covered, branches_total, branches_covered, org_id, last_synced) VALUES ('%s', 'run-%s', '%s', '%s', %s, %s, %s, %s, '%s', '%s')",
		card1CovRepo, id, id, format, lt, lc, bt, bc, org, ts))
}

func card1CovDay(t *testing.T, h *card1CH, org, repo, day, lt, lc, bt, bc string, retracted int) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO testops_coverage_metrics_daily (repo_id, day, lines_total, lines_covered, branches_total, branches_covered, retracted, uncovered_files_count, coverage_regression_count, org_id, computed_at) VALUES ('%s', '%s', %s, %s, %s, %s, %d, 0, 0, '%s', '2026-08-01 10:00:00')",
		repo, day, lt, lc, bt, bc, retracted, org))
}

func card1CovItem(t *testing.T, h *card1CH, org, id, provider, project, status, raw, ts string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO work_items (repo_id, work_item_id, provider, title, type, status, status_raw, project_key, project_id, native_team_key, project_name, assignees, reporter, created_at, updated_at, labels, sprint_id, sprint_name, parent_id, epic_id, url, last_synced, org_id) VALUES ('%s', '%s', '%s', 't', 'task', '%s', '%s', 'k', '%s', 'n', 'p', [], 'r', '2026-05-20 00:00:00.000', '2026-05-20 00:00:00.000', [], '', '', '', '', '', toDateTime64('%s', 3, 'UTC'), '%s')",
		card1CovRepo, id, provider, status, raw, project, ts, org))
}

// card1CovPlantPass plants the PASS rows (S13 pass arm) for org card1Org.
func card1CovPlantPass(t *testing.T, h *card1CH) {
	t.Helper()
	card1CovSnap(t, h, card1Org, "s-lcov-lines", "lcov", "10", "0", "NULL", "NULL", card1CovPost)
	card1CovSnap(t, h, card1Org, "s-lcov-br", "lcov", "NULL", "NULL", "4", "0", card1CovPost)
	card1CovSnap(t, h, card1Org, "s-cob", "cobertura", "10", "0", "NULL", "NULL", card1CovPost)
	card1CovDay(t, h, card1Org, card1CovRepo, "2026-07-01", "10", "0", "NULL", "NULL", 0)
	card1CovDay(t, h, card1Org, "11111111-c4d1-4000-8000-0000000000a2", "2026-07-01", "NULL", "NULL", "4", "0", 0)
	card1CovItem(t, h, card1Org, "wi-review", "github", "ghprojv2:fx#1", "in_review", "Needs  Review", card1CovPost)
	card1CovItem(t, h, card1Org, "wi-wontfix", "github", "ghprojv2:fx#1", "canceled", "WONTFIX", card1CovPost)
}

func card1CHRowCoverage(t *testing.T, h *card1CH) {
	t.Run("arm_PASS", func(t *testing.T) {
		h.truncate(t, card1CovTables...)
		card1CovPlantPass(t, h)
		r := h.run(t, "S13 PASS", "S13")
		h.want(t, "S13 PASS", r, 0, map[string]string{
			"cov_orgs": "1", "cov_rows": "3", "cov_post_lcov": "2", "cov_post_cob": "1",
			"cov_post_lcov_lines_zero": "1", "cov_post_lcov_brfn_zero": "1",
			"cov_post_lines_null": "0", "cov_post_brfn_null": "0", "cov_pre_lines_null": "0", "cov_pre_brfn_null": "0",
			"day_orgs": "1", "day_rows": "2", "day_lines_null": "0", "day_br_null": "0",
			"wi_orgs": "1", "wi_board_items": "2", "wi_target": "2", "wi_target_post": "2", "wi_bad": "0", "wi_bad_post": "0",
		})
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		h.truncate(t, card1CovTables...)
		card1CovPlantPass(t, h)
		card1CovSnap(t, h, card1Org, "s-pre-null", "lcov", "10", "NULL", "NULL", "NULL", card1CovPre)
		card1CovDay(t, h, card1Org, "11111111-c4d1-4000-8000-0000000000a3", "2026-07-02", "NULL", "NULL", "4", "NULL", 0)
		r := h.run(t, "S13 FAIL_trio", "S13")
		h.want(t, "S13 FAIL_trio", r, 0, map[string]string{
			"cov_rows": "4", "cov_pre_lines_null": "1", "cov_pre_brfn_null": "0", "cov_post_lines_null": "0",
			"day_rows": "3", "day_br_null": "1", "day_lines_null": "0", "wi_bad": "0",
		})
		h.truncate(t, card1CovTables...)
		card1CovPlantPass(t, h)
		card1CovItem(t, h, card1Org, "wi-dup", "github", "ghprojv2:fx#1", "unknown", "duplicate", card1CovPost)
		r = h.run(t, "S13 FAIL_14301", "S13")
		h.want(t, "S13 FAIL_14301", r, 0, map[string]string{
			"wi_board_items": "3", "wi_target": "3", "wi_target_post": "3", "wi_bad": "1", "wi_bad_post": "1",
			"cov_pre_lines_null": "0", "day_br_null": "0",
		})
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		h.truncate(t, card1CovTables...)
		card1CovSnap(t, h, card1Org, "s-pre-5", "lcov", "10", "5", "NULL", "NULL", card1CovPre)
		r := h.run(t, "S13 NOT_EXERCISED", "S13")
		h.want(t, "S13 NOT_EXERCISED", r, 0, map[string]string{
			"cov_rows": "1", "cov_post_lcov": "0", "cov_post_cob": "0", "cov_post_lcov_lines_zero": "0",
			"cov_pre_lines_null": "0", "day_rows": "0", "wi_board_items": "0", "wi_target": "0", "wi_target_post": "0", "wi_bad": "0",
		})
	})
	t.Run("mutant_noise", func(t *testing.T) {
		h.truncate(t, card1CovTables...)
		card1CovPlantPass(t, h)
		// other org snapshot and item are not read
		card1CovSnap(t, h, card1Other, "s-other-null", "lcov", "10", "NULL", "4", "NULL", card1CovPost)
		card1CovItem(t, h, card1Other, "wi-other-bad", "github", "ghprojv2:fx#1", "unknown", "duplicate", card1CovPost)
		// snapshot NULL row before the window start (2026-05-12)
		card1CovSnap(t, h, card1Org, "s-old-null", "lcov", "10", "NULL", "NULL", "NULL", "2026-05-11 10:00:00.000")
		// retracted daily NULL row: counts in day_rows, never in *_null
		card1CovDay(t, h, card1Org, "11111111-c4d1-4000-8000-0000000000a4", "2026-07-03", "10", "NULL", "4", "NULL", 1)
		// gitlab provider with a ghprojv2 id: not read
		card1CovItem(t, h, card1Org, "wi-gitlab", "gitlab", "ghprojv2:fx#1", "unknown", "duplicate", card1CovPost)
		// two versions of one board item: old bad, new good
		card1CovItem(t, h, card1Org, "wi-versioned", "github", "ghprojv2:fx#1", "unknown", "duplicate", "2026-08-01 09:00:00.000")
		card1CovItem(t, h, card1Org, "wi-versioned", "github", "ghprojv2:fx#1", "canceled", "Duplicate", "2026-08-01 11:00:00.000")
		r := h.run(t, "S13 mutant_noise", "S13")
		h.want(t, "S13 mutant_noise", r, 0, map[string]string{
			"cov_orgs": "1", "cov_rows": "3", "cov_post_lines_null": "0", "cov_post_brfn_null": "0", "cov_pre_lines_null": "0",
			"day_orgs": "1", "day_rows": "3", "day_lines_null": "0", "day_br_null": "0",
			"wi_orgs": "1", "wi_board_items": "3", "wi_target_post": "3", "wi_bad": "0", "wi_bad_post": "0",
		})
	})
	t.Run("fire", func(t *testing.T) {
		h.fire(t, "S13", "> 9900000")
	})
}
