//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

// DO NOT MERGE. CH-LIVE-1 S11 (CHAOS-14006): arms for the retired-day and stale-day counts. Every repo id is synthetic.
const (
	c14006RepoA = "11111111-c4d1-4000-8000-0000000000a1"
	c14006RepoB = "11111111-c4d1-4000-8000-0000000000b1"
	c14006RepoC = "11111111-c4d1-4000-8000-0000000000c1"
	c14006RepoD = "11111111-c4d1-4000-8000-0000000000d1"
	c14006RepoE = "11111111-c4d1-4000-8000-0000000000e1"
	c14006RepoF = "11111111-c4d1-4000-8000-0000000000f1"
	c14006RepoG = "11111111-c4d1-4000-8000-0000000000a2"
)

func card1CHRow14006(t *testing.T, h *card1CH) {
	// metric plants one testops_test_metrics_daily row: day 'YYYY-MM-DD', computed 'YYYY-MM-DD hh:mm:ss'.
	metric := func(org, repo, day, computed string, retracted int) {
		h.exec(t, fmt.Sprintf("INSERT INTO testops_test_metrics_daily (org_id, repo_id, day, total_cases, passed_count, failed_count, "+
			"skipped_count, quarantined_count, pass_rate, failure_rate, flake_rate, retry_dependency_rate, total_suites, "+
			"failure_recurrence_score, computed_at, retracted) VALUES ('%s', '%s', toDate('%s'), 1, 1, 0, 0, 0, 1, 0, 0, 0, 1, 0, "+
			"toDateTime('%s', 'UTC'), %d)", org, repo, day, computed, retracted))
	}
	// suite plants one test_suite_results row started at 'YYYY-MM-DD hh:mm:ss.fff'.
	suite := func(org, repo, id, started string, retracted int) {
		h.exec(t, fmt.Sprintf("INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, suite_name, total_count, passed_count, "+
			"failed_count, skipped_count, started_at, last_synced, retracted) VALUES ('%s', '%s', 'run-%s', 'suite-%s', 'suite', 1, 1, 0, 0, "+
			"toDateTime64('%s', 3, 'UTC'), toDateTime64('2026-07-31 00:00:00.000', 3, 'UTC'), %d)", org, repo, id, id, started, retracted))
	}
	reset := func() { h.truncate(t, "testops_test_metrics_daily", "test_suite_results") }

	t.Run("arm_PASS", func(t *testing.T) {
		reset()
		metric(card1Org, c14006RepoA, "2026-07-30", "2026-07-30 05:00:00", 0)
		metric(card1Org, c14006RepoA, "2026-07-30", "2026-07-31 03:00:00", 1)
		suite(card1Org, c14006RepoA, "a1", "2026-07-31 09:00:00.000", 0)
		r := h.run(t, "S11 PASS", "S11")
		h.want(t, "S11 PASS", r, 0, map[string]string{"org_keys": "1", "orgs": "1", "retired_since_t": "1",
			"keys_written_since_t": "1", "markers_since_t": "1", "stale_since_t": "0", "stale_before_t": "0"})
	})

	t.Run("arm_FAIL", func(t *testing.T) {
		reset()
		metric(card1Org, c14006RepoB, "2026-07-30", "2026-07-31 04:00:00", 0)
		r := h.run(t, "S11 FAIL", "S11")
		h.want(t, "S11 FAIL", r, 0, map[string]string{"org_keys": "1", "orgs": "1", "retired_since_t": "0",
			"keys_written_since_t": "1", "markers_since_t": "0", "stale_since_t": "1", "stale_before_t": "0"})
	})

	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		reset()
		// C: live row before T, its day has a live suite. D: pre-T stale key (no suite).
		metric(card1Org, c14006RepoC, "2026-07-29", "2026-07-20 05:00:00", 0)
		suite(card1Org, c14006RepoC, "c1", "2026-07-29 10:00:00.000", 0)
		metric(card1Org, c14006RepoD, "2026-07-15", "2026-07-20 05:00:00", 0)
		r := h.run(t, "S11 NOT_EXERCISED", "S11")
		h.want(t, "S11 NOT_EXERCISED", r, 0, map[string]string{"org_keys": "2", "orgs": "1", "retired_since_t": "0",
			"keys_written_since_t": "0", "markers_since_t": "0", "stale_since_t": "0", "stale_before_t": "1"})
	})

	t.Run("mutant_retracted_suite_not_live", func(t *testing.T) {
		reset()
		// The only suite of the day is retracted: the day stays stale (stale_since_t = 1).
		metric(card1Org, c14006RepoE, "2026-07-30", "2026-07-31 04:00:00", 0)
		suite(card1Org, c14006RepoE, "e1", "2026-07-30 10:00:00.000", 1)
		r := h.run(t, "S11 mutant retracted suite", "S11")
		h.want(t, "S11 mutant retracted suite", r, 0, map[string]string{"org_keys": "1", "stale_since_t": "1", "stale_before_t": "0"})
	})

	t.Run("mutant_other_org_not_counted", func(t *testing.T) {
		reset()
		// F: org row, stale; a live suite of the same repo and day under the other org does not make it live.
		metric(card1Org, c14006RepoF, "2026-07-30", "2026-07-31 04:00:00", 0)
		suite(card1Other, c14006RepoF, "f1", "2026-07-30 10:00:00.000", 0)
		// G: a retired key of the other org counts nowhere.
		metric(card1Other, c14006RepoG, "2026-07-30", "2026-07-31 03:00:00", 1)
		r := h.run(t, "S11 mutant other org", "S11")
		h.want(t, "S11 mutant other org", r, 0, map[string]string{"org_keys": "1", "orgs": "1", "retired_since_t": "0",
			"markers_since_t": "0", "stale_since_t": "1"})
	})

	t.Run("fire", func(t *testing.T) { h.fire(t, "S11", "> 3000000") })
}
