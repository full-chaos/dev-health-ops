//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

const card1T13981 = "testops_run_report_completeness"

// card1Ins13981 plants one completeness row. reasons is a SQL array literal; ts a 'YYYY-MM-DD hh:mm:ss.fff' string.
func card1Ins13981(t *testing.T, h *card1CH, org, repo, run, provider string, complete int, reasons, ts string, version int) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO "+card1T13981+" (org_id, repo_id, run_id, run_attempt, provider, complete, reasons, reports_expected, reports_admitted, last_synced, verdict_version) "+
		"VALUES ('%s', '%s', '%s', 1, '%s', %d, %s, 2, 1, '%s', %d)", org, repo, run, provider, complete, reasons, ts, version))
}

// card1CHRow13981 runs S12 (CHAOS-13981) on planted rows: PASS, FAIL, NOT_EXERCISED, a FINAL mutant, an org mutant and the gate fire.
func card1CHRow13981(t *testing.T, h *card1CH) {
	const (
		repoA = "11111111-c4d1-4000-8000-0000000000a1"
		repoB = "11111111-c4d1-4000-8000-0000000000a2"
	)
	t.Run("arm_PASS", func(t *testing.T) {
		h.truncate(t, card1T13981)
		card1Ins13981(t, h, card1Org, repoA, "run-pass-1", "gitlab_ci", 1, "[]", "2026-08-05 10:00:00.000", 1)
		card1Ins13981(t, h, card1Org, repoB, "run-pass-2", "gitlab_ci", 0, "['artifact_oversized']", "2026-08-06 12:30:00.000", 2)
		r := h.run(t, "arm_PASS", "S12")
		h.want(t, "arm_PASS", r, 0, map[string]string{
			"orgs": "1", "org_rows": "2", "gitlab_rows": "2", "gitlab_rows_since": "2",
			"gitlab_complete_since": "1", "gitlab_partial_since": "1", "gitlab_partial_no_reason": "0",
			"gitlab_repos": "2", "gitlab_last_day": "2026-08-06",
		})
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		h.truncate(t, card1T13981)
		card1Ins13981(t, h, card1Org, repoA, "run-fail-1", "gitlab_ci", 0, "[]", "2026-08-05 10:00:00.000", 1)
		r := h.run(t, "arm_FAIL", "S12")
		h.want(t, "arm_FAIL", r, 0, map[string]string{
			"orgs": "1", "org_rows": "1", "gitlab_rows_since": "1", "gitlab_complete_since": "0",
			"gitlab_partial_since": "1", "gitlab_partial_no_reason": "1",
		})
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		h.truncate(t, card1T13981)
		card1Ins13981(t, h, card1Org, repoA, "run-ne-1", "github", 1, "[]", "2026-08-01 10:00:00.000", 1)
		card1Ins13981(t, h, card1Org, repoB, "run-ne-2", "gitlab_ci", 1, "[]", "2026-08-01 11:00:00.000", 2)
		r := h.run(t, "arm_NOT_EXERCISED", "S12")
		h.want(t, "arm_NOT_EXERCISED", r, 0, map[string]string{
			"orgs": "1", "org_rows": "2", "gitlab_rows": "1", "gitlab_rows_since": "0",
			"gitlab_complete_since": "0", "gitlab_partial_since": "0", "gitlab_partial_no_reason": "0",
			"gitlab_repos": "1", "gitlab_last_day": "2026-08-01",
		})
	})
	t.Run("mutant_FINAL", func(t *testing.T) {
		// Same key twice: version 1 partial with no reason, version 2 complete. FINAL keeps the complete row only.
		h.truncate(t, card1T13981)
		card1Ins13981(t, h, card1Org, repoA, "run-final-1", "gitlab_ci", 0, "[]", "2026-08-05 10:00:00.000", 1)
		card1Ins13981(t, h, card1Org, repoA, "run-final-1", "gitlab_ci", 1, "[]", "2026-08-05 10:00:00.000", 2)
		r := h.run(t, "mutant_FINAL", "S12")
		h.want(t, "mutant_FINAL", r, 0, map[string]string{
			"orgs": "1", "org_rows": "1", "gitlab_rows": "1", "gitlab_rows_since": "1",
			"gitlab_complete_since": "1", "gitlab_partial_since": "0", "gitlab_partial_no_reason": "0",
		})
	})
	t.Run("mutant_org", func(t *testing.T) {
		h.truncate(t, card1T13981)
		card1Ins13981(t, h, card1Other, repoA, "run-org-1", "gitlab_ci", 0, "[]", "2026-08-05 10:00:00.000", 1)
		r := h.run(t, "mutant_org", "S12")
		h.want(t, "mutant_org", r, 0, map[string]string{
			"orgs": "0", "org_rows": "0", "gitlab_rows": "0", "gitlab_rows_since": "0", "gitlab_partial_no_reason": "0",
		})
	})
	t.Run("fire", func(t *testing.T) {
		h.fire(t, "S12", "> 4000000")
	})
}
