//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

// CHAOS-14673 (S2): late reviews (review stamped on a later UTC day than its submit day, PR older than the review day)
// against the user_metrics_daily reviews_given the same day. Every id here is synthetic.
const (
	c14673Repo  = "11111111-c4d1-4000-8000-0000000000a1"
	c14673Repo2 = "11111111-c4d1-4000-8000-0000000000a2"
)

func c14673PR(h *card1CH, t *testing.T, org, repo string, number int, created string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO git_pull_requests (repo_id, number, created_at, last_synced, org_id) VALUES ('%s', %d, '%s', '2026-08-06 06:00:00.000', '%s')",
		repo, number, created, org))
}

func c14673Review(h *card1CH, t *testing.T, org, repo string, number int, id, submitted, synced string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO git_pull_request_reviews (repo_id, number, review_id, reviewer, state, submitted_at, last_synced, org_id) VALUES ('%s', %d, '%s', 'rev-a', 'APPROVED', '%s', '%s', '%s')",
		repo, number, id, submitted, synced, org))
}

func c14673UMD(h *card1CH, t *testing.T, org, repo, author, day string, given, retracted int, computed string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO user_metrics_daily (repo_id, day, author_email, reviews_given, retracted, computed_at, org_id) VALUES ('%s', '%s', '%s', %d, %d, '%s', '%s')",
		repo, day, author, given, retracted, computed, org))
}

func c14673Reset(h *card1CH, t *testing.T) {
	t.Helper()
	h.truncate(t, "git_pull_request_reviews", "git_pull_requests", "user_metrics_daily")
}

func card1CHRow14673(t *testing.T, h *card1CH) {
	t.Run("arm_PASS", func(t *testing.T) {
		c14673Reset(h, t)
		c14673PR(h, t, card1Org, c14673Repo, 1, "2026-08-04 09:00:00.000")
		c14673Review(h, t, card1Org, c14673Repo, 1, "rv-1", "2026-08-08 16:00:00.000", "2026-08-09 03:00:00.000")
		c14673UMD(h, t, card1Org, c14673Repo, "a@example.test", "2026-08-08", 1, 0, "2026-08-09 04:00:00")
		r := h.run(t, "PASS", "S2")
		h.want(t, "PASS", r, 0, map[string]string{"days_with_late": "1", "late_reviews_total": "1",
			"days_late_and_counted": "1", "days_late_not_counted": "0", "umd_orgs": "1"})
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		c14673Reset(h, t)
		c14673PR(h, t, card1Org, c14673Repo, 1, "2026-08-04 09:00:00.000")
		c14673Review(h, t, card1Org, c14673Repo, 1, "rv-1", "2026-08-08 16:00:00.000", "2026-08-09 03:00:00.000")
		c14673UMD(h, t, card1Org, c14673Repo, "a@example.test", "2026-08-08", 0, 0, "2026-08-09 04:00:00")
		// second key: older row counts 1, newest row is retracted (retracted newest wins, so it must not count)
		c14673UMD(h, t, card1Org, c14673Repo, "b@example.test", "2026-08-08", 1, 0, "2026-08-09 04:00:00")
		c14673UMD(h, t, card1Org, c14673Repo, "b@example.test", "2026-08-08", 1, 1, "2026-08-09 05:00:00")
		r := h.run(t, "FAIL", "S2")
		h.want(t, "FAIL", r, 0, map[string]string{"days_with_late": "1", "late_reviews_total": "1",
			"days_late_and_counted": "0", "days_late_not_counted": "1", "umd_orgs": "1"})
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		c14673Reset(h, t)
		c14673PR(h, t, card1Org, c14673Repo, 1, "2026-08-04 09:00:00.000")
		c14673Review(h, t, card1Org, c14673Repo, 1, "rv-1", "2026-08-08 16:00:00.000", "2026-08-08 18:00:00.000")
		c14673UMD(h, t, card1Org, c14673Repo, "a@example.test", "2026-08-08", 1, 0, "2026-08-09 04:00:00")
		r := h.run(t, "NOT_EXERCISED", "S2")
		h.want(t, "NOT_EXERCISED", r, 0, map[string]string{"days_with_late": "0", "late_reviews_total": "0",
			"days_late_and_counted": "0", "days_late_not_counted": "0", "umd_orgs": "1"})
	})
	t.Run("mutant_pass_noise", func(t *testing.T) {
		c14673Reset(h, t)
		// the PASS rows
		c14673PR(h, t, card1Org, c14673Repo, 1, "2026-08-04 09:00:00.000")
		c14673Review(h, t, card1Org, c14673Repo, 1, "rv-1", "2026-08-08 16:00:00.000", "2026-08-09 03:00:00.000")
		c14673UMD(h, t, card1Org, c14673Repo, "a@example.test", "2026-08-08", 1, 0, "2026-08-09 04:00:00")
		// PR created ON the review day: late review, but the PR is not older than the review day
		c14673PR(h, t, card1Org, c14673Repo2, 2, "2026-08-08 09:00:00.000")
		c14673Review(h, t, card1Org, c14673Repo2, 2, "rv-2", "2026-08-08 16:00:00.000", "2026-08-09 03:00:00.000")
		// review submitted before the review-day window, synced late
		c14673Review(h, t, card1Org, c14673Repo, 1, "rv-3", "2026-08-05 16:00:00.000", "2026-08-09 03:00:00.000")
		// the PASS review rows under the other org (own PR row, own umd row with a different count)
		c14673PR(h, t, card1Other, c14673Repo, 1, "2026-08-04 09:00:00.000")
		c14673Review(h, t, card1Other, c14673Repo, 1, "rv-1", "2026-08-08 16:00:00.000", "2026-08-09 03:00:00.000")
		c14673UMD(h, t, card1Other, c14673Repo, "c@example.test", "2026-08-08", 7, 0, "2026-08-09 04:00:00")
		r := h.run(t, "mutant_pass_noise", "S2")
		h.want(t, "mutant_pass_noise", r, 0, map[string]string{"days_with_late": "1", "late_reviews_total": "1",
			"days_late_and_counted": "1", "days_late_not_counted": "0", "umd_orgs": "1"})
	})
	t.Run("fire", func(t *testing.T) {
		h.fire(t, "S2", "> 2400000")
	})
}
