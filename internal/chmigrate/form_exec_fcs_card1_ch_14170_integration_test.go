//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

// CHAOS-14170 (S10): open work items whose last transition is terminal, per provider. Synthetic ids only.
func card1CHRow14170(t *testing.T, h *card1CH) {
	const (
		repoA = "11111111-c4d1-4000-8000-0000000000a1"
		repoB = "11111111-c4d1-4000-8000-0000000000a2"
		repoC = "11111111-c4d1-4000-8000-0000000000a3"
	)
	item := func(t *testing.T, org, repo, id, provider, status, synced string) {
		t.Helper()
		h.exec(t, fmt.Sprintf("INSERT INTO work_items (org_id, repo_id, work_item_id, provider, status, created_at, updated_at, last_synced) VALUES ('%s', '%s', '%s', '%s', '%s', '2026-08-01 08:00:00.000', '2026-08-01 08:00:00.000', '%s')",
			org, repo, id, provider, status, synced))
	}
	tr := func(t *testing.T, org, repo, id, provider, to, raw, at, synced string) {
		t.Helper()
		h.exec(t, fmt.Sprintf("INSERT INTO work_item_transitions (org_id, repo_id, work_item_id, occurred_at, tie_ordinal, provider, to_status, to_status_raw, last_synced) VALUES ('%s', '%s', '%s', '%s', 0, '%s', '%s', '%s', '%s')",
			org, repo, id, at, provider, to, raw, synced))
	}
	// reopened: done at 09:00, then in_progress (unlabeled:done) at 10:00
	reopened := func(t *testing.T, org, repo, id string) {
		t.Helper()
		item(t, org, repo, id, "github", "in_progress", "2026-08-03 10:00:00.000")
		tr(t, org, repo, id, "github", "done", "labeled:done", "2026-08-03 09:00:00.000", "2026-08-03 09:00:00.000")
		tr(t, org, repo, id, "github", "in_progress", "unlabeled:done", "2026-08-03 10:00:00.000", "2026-08-03 10:00:00.000")
	}
	// stuck: item open, last transition done
	stuck := func(t *testing.T, org, repo, id, provider string) {
		t.Helper()
		item(t, org, repo, id, provider, "in_progress", "2026-08-03 10:00:00.000")
		tr(t, org, repo, id, provider, "in_progress", "opened", "2026-08-03 08:00:00.000", "2026-08-03 08:00:00.000")
		tr(t, org, repo, id, provider, "done", "labeled:done", "2026-08-03 09:00:00.000", "2026-08-03 09:00:00.000")
	}
	reset := func(t *testing.T) { t.Helper(); h.truncate(t, "work_items", "work_item_transitions") }

	t.Run("arm_PASS", func(t *testing.T) {
		reset(t)
		reopened(t, card1Org, repoA, "gh:fx/r#1")
		r := h.run(t, "14170 PASS", "S10")
		h.want(t, "14170 PASS", r, 0, map[string]string{"github_open_checked": "1", "github_bad": "0", "gitlab_open_checked": "0", "gitlab_bad": "0", "unlabeled_rows_since": "1", "item_orgs": "1"})
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		reset(t)
		stuck(t, card1Org, repoA, "gh:fx/r#1", "github")
		r := h.run(t, "14170 FAIL", "S10")
		h.want(t, "14170 FAIL", r, 0, map[string]string{"github_open_checked": "1", "github_bad": "1", "unlabeled_rows_since": "0", "item_orgs": "1"})
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		reset(t)
		item(t, card1Org, repoA, "gh:fx/r#2", "github", "done", "2026-08-03 10:00:00.000")
		tr(t, card1Org, repoA, "gh:fx/r#2", "github", "done", "labeled:done", "2026-08-03 09:00:00.000", "2026-08-03 09:00:00.000")
		r := h.run(t, "14170 NOT_EXERCISED", "S10")
		h.want(t, "14170 NOT_EXERCISED", r, 0, map[string]string{"github_open_checked": "0", "github_bad": "0", "gitlab_open_checked": "0", "item_orgs": "1"})
	})
	t.Run("mutant_old_done_version", func(t *testing.T) {
		reset(t)
		reopened(t, card1Org, repoA, "gh:fx/r#1")
		// an older version of the same item (earlier last_synced) says done; argMax by last_synced ignores it
		item(t, card1Org, repoA, "gh:fx/r#1", "github", "done", "2026-08-02 09:00:00.000")
		r := h.run(t, "14170 mutant old version", "S10")
		h.want(t, "14170 mutant old version", r, 0, map[string]string{"github_open_checked": "1", "github_bad": "0", "unlabeled_rows_since": "1", "item_orgs": "1"})
	})
	t.Run("mutant_other_org", func(t *testing.T) {
		reset(t)
		reopened(t, card1Org, repoA, "gh:fx/r#1")
		stuck(t, card1Other, repoB, "gh:fx/r#9", "github")
		r := h.run(t, "14170 mutant other org", "S10")
		h.want(t, "14170 mutant other org", r, 0, map[string]string{"github_open_checked": "1", "github_bad": "0", "unlabeled_rows_since": "1", "item_orgs": "1"})
	})
	t.Run("mutant_gitlab_bad", func(t *testing.T) {
		reset(t)
		reopened(t, card1Org, repoA, "gh:fx/r#1")
		stuck(t, card1Org, repoC, "gl:fx/r#3", "gitlab")
		r := h.run(t, "14170 mutant gitlab", "S10")
		h.want(t, "14170 mutant gitlab", r, 0, map[string]string{"github_open_checked": "1", "github_bad": "0", "gitlab_open_checked": "1", "gitlab_bad": "1", "unlabeled_rows_since": "1", "item_orgs": "1"})
	})
	t.Run("fire", func(t *testing.T) { h.fire(t, "S10", "> 4000000") })
}
