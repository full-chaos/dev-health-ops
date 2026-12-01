//go:build integration

package chmigrate_test

import (
	"fmt"
	"strings"
	"testing"
)

// card1CHRow14562 plants S6, S7, S8 (CHAOS-14562, FORM-14544-SEL-4 S3, S4, S5 with lowered caps). Fixture: one retracted run
// (suite day D = 2026-11-20, retraction stamp 12:00:00) with its own record ('touched' on D at 12:05, so cut = 2026-11-24) and
// window marks on D+1 .. cut; expected days D .. cut = 5 repo-days.
func card1CHRow14562(t *testing.T, h *card1CH) {
	const (
		repo  = "11111111-c4d1-4000-8000-0000000000a1"
		repo2 = "22222222-c4d1-4000-8000-0000000000b1"
		suite = "INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, report_slot, suite_name, total_count, passed_count, failed_count, started_at, finished_at, last_synced, run_attempt, retracted) VALUES "
		marks = "INSERT INTO daily_metrics_touched_days (org_id, day, repo_id, kind, at) VALUES "
		tmd   = "INSERT INTO testops_test_metrics_daily (org_id, repo_id, day, computed_at) VALUES "
		trc   = "INSERT INTO testops_release_confidence (org_id, repo_id, day, computed_at) VALUES "
	)
	tables := []string{"test_suite_results", "daily_metrics_touched_days", "testops_test_metrics_daily", "testops_release_confidence"}
	days := []string{"2026-11-20", "2026-11-21", "2026-11-22", "2026-11-23", "2026-11-24"}
	suiteRow := func(org, repoID, run, stamp string, retracted int) string {
		return fmt.Sprintf("('%s', '%s', '%s', '%s-s1', 'agg', 's1', 4, 4, 0, '2026-11-20 10:00:00.000', '2026-11-20 10:05:00.000', '%s', 1, %d)",
			org, repoID, run, run, stamp, retracted)
	}
	// plant writes the retracted run, its record and window marks, and a recompute per day; computedAt[day] overrides 12:11:00.
	plant := func(t *testing.T, override map[string]string) {
		t.Helper()
		h.exec(t, suite+suiteRow(card1Org, repo, "r1", "2026-11-24 12:00:00.000", 1))
		var m, c []string
		for i, day := range days {
			kind := "touched_testops_window"
			if i == 0 {
				kind = "touched"
			}
			m = append(m, fmt.Sprintf("('%s', '%s', '%s', '%s', '2026-11-24 12:05:00.000')", card1Org, day, repo, kind))
			at := "2026-11-24 12:11:00"
			if v, ok := override[day]; ok {
				at = v
			}
			c = append(c, fmt.Sprintf("('%s', '%s', '%s', '%s')", card1Org, repo, day, at))
		}
		h.exec(t, marks+strings.Join(m, ", "))
		h.exec(t, tmd+strings.Join(c, ", "))
		h.exec(t, trc+strings.Join(c, ", "))
	}
	s6 := map[string]string{"newest_keys": "1", "retracted_keys": "1", "stamped_before_t332_keys": "0", "retracted_runs": "1", "retracted_repos": "1",
		"first_retracted_day": "2026-11-20", "last_retracted_day": "2026-11-20", "first_stamp_day": "2026-11-24", "last_stamp_day": "2026-11-24"}
	pass := map[string]string{"expected_keys": "5", "repos": "1", "norow": "0", "missing_mark": "0", "fresh": "5", "pending": "0", "unmarked": "0", "w_keys": "0", "w_repos": "0"}

	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		h.truncate(t, tables...)
		h.exec(t, suite+suiteRow(card1Org, repo, "n1", "2026-11-24 12:00:00.000", 0))
		r6 := h.run(t, "14562 NOT_EXERCISED", "S6")
		h.want(t, "S6 NOT_EXERCISED", r6, 0, map[string]string{"newest_keys": "1", "retracted_keys": "0", "retracted_runs": "0"})
		for _, id := range []string{"S7", "S8"} {
			h.want(t, id+" NOT_EXERCISED", h.run(t, "14562 NOT_EXERCISED", id), 0, map[string]string{"expected_keys": "0", "pending": "0", "unmarked": "0", "missing_mark": "0", "w_keys": "0"})
		}
	})
	t.Run("arm_PASS", func(t *testing.T) {
		h.truncate(t, tables...)
		plant(t, nil)
		h.want(t, "S6 PASS", h.run(t, "14562 PASS", "S6"), 0, s6)
		for _, id := range []string{"S7", "S8"} {
			h.want(t, id+" PASS", h.run(t, "14562 PASS", id), 0, pass)
		}
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		h.truncate(t, tables...)
		plant(t, map[string]string{"2026-11-22": "2026-11-24 12:06:00"}) // mark + 60 s
		want := map[string]string{"expected_keys": "5", "repos": "1", "norow": "0", "missing_mark": "0", "fresh": "4", "pending": "1", "unmarked": "0",
			"w_keys": "1", "w_repos": "1", "w_from": "2026-11-20", "w_to": "2026-11-20", "w_through": "2026-11-22", "w_repo_cuts": "[11111111]"}
		for _, id := range []string{"S7", "S8"} {
			h.want(t, id+" FAIL", h.run(t, "14562 FAIL", id), 0, want)
		}
	})
	t.Run("mutant_org", func(t *testing.T) {
		h.truncate(t, tables...)
		plant(t, nil)
		// another org retracts a run with no marks and no metrics: no key, no change.
		h.exec(t, suite+suiteRow(card1Other, repo2, "o1", "2026-11-24 12:00:00.000", 1))
		h.want(t, "S6 mutant_org", h.run(t, "14562 mutant_org", "S6"), 0, s6)
		for _, id := range []string{"S7", "S8"} {
			h.want(t, id+" mutant_org", h.run(t, "14562 mutant_org", id), 0, pass)
		}
	})
	t.Run("fire", func(t *testing.T) {
		for _, id := range []string{"S6", "S7", "S8"} {
			h.fire(t, id, "> 3000000")
		}
	})
}
