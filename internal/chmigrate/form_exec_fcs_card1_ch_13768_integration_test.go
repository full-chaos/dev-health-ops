//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

// card1TSR13768 inserts one test_suite_results row (CHAOS-13768, S9). Synthetic ids only.
func card1TSR13768(t *testing.T, h *card1CH, org, repo, run, suite, name string, total int, synced string, retracted int) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO test_suite_results (repo_id, run_id, suite_id, suite_name, total_count, passed_count, failed_count, skipped_count, org_id, last_synced, retracted) "+
		"VALUES ('%s', '%s', '%s', '%s', %d, %d, 0, 0, '%s', '%s', %d)", repo, run, suite, name, total, total, org, synced, retracted))
}

// card1CHRow13768 plants S9 (CHAOS-13768) fixtures per WANT arm, fires the cost gate and runs three mutants.
func card1CHRow13768(t *testing.T, h *card1CH) {
	const (
		repo  = "11111111-c4d1-4000-8000-0000000000a1"
		since = "2026-07-28 10:00:00.000"
		old   = "2026-07-20 10:00:00.000"
	)
	plantPass := func(t *testing.T) {
		h.truncate(t, "test_suite_results")
		card1TSR13768(t, h, card1Org, repo, "r1", "s1", "src/app/a.test.ts", 3, since, 0)
		card1TSR13768(t, h, card1Org, repo, "r1", "s2", "e2e/x.spec.ts", 5, since, 0)
	}
	passWant := func() map[string]string {
		return map[string]string{
			"orgs": "1", "org_suites_all": "2", "org_suites_since": "2", "vitest_runs_since": "1",
			"vitest_suite_rows_since": "1", "vitest_cases_since": "3", "vitest_repos": "1", "vitest_last_day": "2026-07-28",
		}
	}
	t.Run("arm_PASS", func(t *testing.T) {
		plantPass(t)
		r := h.run(t, "13768 PASS", "S9")
		h.want(t, "13768 PASS", r, 0, passWant())
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		h.truncate(t, "test_suite_results")
		card1TSR13768(t, h, card1Org, repo, "r1", "s2", "e2e/x.spec.ts", 5, since, 0)
		r := h.run(t, "13768 FAIL", "S9")
		h.want(t, "13768 FAIL", r, 0, map[string]string{
			"orgs": "1", "org_suites_all": "1", "org_suites_since": "1", "vitest_runs_since": "0",
			"vitest_suite_rows_since": "0", "vitest_cases_since": "0", "vitest_repos": "0",
		})
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		h.truncate(t, "test_suite_results")
		card1TSR13768(t, h, card1Org, repo, "r1", "s1", "src/app/a.test.ts", 3, old, 0)
		card1TSR13768(t, h, card1Org, repo, "r1", "s2", "e2e/x.spec.ts", 5, old, 0)
		r := h.run(t, "13768 NOT_EXERCISED", "S9")
		h.want(t, "13768 NOT_EXERCISED", r, 0, map[string]string{
			"orgs": "1", "org_suites_all": "2", "org_suites_since": "0", "vitest_runs_since": "0",
			"vitest_suite_rows_since": "0", "vitest_cases_since": "0", "vitest_repos": "0", "vitest_last_day": "2026-07-20",
		})
	})
	t.Run("mutant_retracted", func(t *testing.T) {
		plantPass(t)
		card1TSR13768(t, h, card1Org, repo, "r1", "s3", "src/b.test.ts", 7, since, 1)
		r := h.run(t, "13768 mutant retracted", "S9")
		h.want(t, "13768 mutant retracted", r, 0, passWant())
	})
	t.Run("mutant_other_org", func(t *testing.T) {
		plantPass(t)
		card1TSR13768(t, h, card1Other, "11111111-c4d1-4000-8000-0000000000a2", "r2", "s4", "src/c.test.ts", 7, since, 0)
		r := h.run(t, "13768 mutant other org", "S9")
		h.want(t, "13768 mutant other org", r, 0, passWant())
	})
	t.Run("mutant_before_bound", func(t *testing.T) {
		plantPass(t)
		card1TSR13768(t, h, card1Org, repo, "r0", "s5", "src/d.test.ts", 7, "2026-07-25 23:59:59.000", 0)
		r := h.run(t, "13768 mutant before bound", "S9")
		w := passWant()
		w["org_suites_all"] = "3"
		h.want(t, "13768 mutant before bound", r, 0, w)
	})
	t.Run("fire", func(t *testing.T) {
		h.fire(t, "S9", "> 9900000")
	})
}
