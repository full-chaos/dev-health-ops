//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

// card1CHRow14191 plants the S3 (CHAOS-14191) arms: same-instant transitions of an item inside its cycle window, split
// by the cycle row's active / wait hours. Every repo and org id is synthetic.
func card1CHRow14191(t *testing.T, h *card1CH) {
	const repo = "11111111-c4d1-4000-8000-0000000000a1"
	tables := []string{"work_item_transitions", "work_item_cycle_times"}

	// transition plants one transition row; cycle plants one cycle row (explicit columns, NOT NULL ones without DEFAULT set).
	transition := func(org, item, at string, ordinal int, to string) {
		h.exec(t, fmt.Sprintf("INSERT INTO work_item_transitions (repo_id, work_item_id, occurred_at, provider, from_status, to_status, "+
			"from_status_raw, to_status_raw, actor, last_synced, org_id, tie_ordinal) VALUES ('%s', '%s', '%s', 'github', 'todo', '%s', "+
			"'todo', '%s', 'fx', '2026-08-07 00:00:00.000', '%s', %d)", repo, item, at, to, to, org, ordinal))
	}
	cycle := func(org, item, started, completed, computed string, active, wait int) {
		h.exec(t, fmt.Sprintf("INSERT INTO work_item_cycle_times (work_item_id, provider, day, work_scope_id, type, status, created_at, "+
			"started_at, completed_at, computed_at, active_time_hours, wait_time_hours, org_id) VALUES ('%s', 'github', '2026-08-06', "+
			"'fx/r', 'issue', 'done', '2026-08-04 00:00:00', '%s', '%s', '%s', %d, %d, '%s')", item, started, completed, computed, active, wait, org))
	}
	// plantPass plants the PASS fixture of item under org: a tie at 06:00 (ordinals 0 and 1) and one row at 01:00, in a
	// cycle 08-05 00:00 .. 08-06 00:00 computed 08-07.
	plantPass := func(org, item string, wait int) {
		cycle(org, item, "2026-08-05 00:00:00", "2026-08-06 00:00:00", "2026-08-07 00:00:00", 18, wait)
		transition(org, item, "2026-08-05 06:00:00.000", 0, "blocked")
		transition(org, item, "2026-08-05 06:00:00.000", 1, "in_progress")
		transition(org, item, "2026-08-05 01:00:00.000", 0, "in_progress")
	}

	t.Run("arm_PASS", func(t *testing.T) {
		h.truncate(t, tables...)
		plantPass(card1Org, "gh:fx/r#1", 6)
		r := h.run(t, "PASS", "S3")
		h.want(t, "S3 PASS", r, 0, map[string]string{
			"tie_items_in_cycle": "1", "tie_items_nonzero_split": "1", "tie_items_one_sided": "0",
			"transition_orgs": "1", "transition_rows": "3", "tie_instants_all": "1",
		})
	})

	t.Run("arm_FAIL", func(t *testing.T) {
		h.truncate(t, tables...)
		plantPass(card1Org, "gh:fx/r#1", 0)
		r := h.run(t, "FAIL", "S3")
		h.want(t, "S3 FAIL", r, 0, map[string]string{
			"tie_items_in_cycle": "1", "tie_items_nonzero_split": "0", "tie_items_one_sided": "1",
			"transition_orgs": "1", "transition_rows": "3", "tie_instants_all": "1",
		})
	})

	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		h.truncate(t, tables...)
		cycle(card1Org, "gh:fx/r#1", "2026-08-05 00:00:00", "2026-08-06 00:00:00", "2026-08-07 00:00:00", 18, 6)
		transition(card1Org, "gh:fx/r#1", "2026-08-05 06:00:00.000", 0, "blocked")
		transition(card1Org, "gh:fx/r#1", "2026-08-05 07:00:00.000", 0, "in_progress")
		r := h.run(t, "NOT_EXERCISED", "S3")
		h.want(t, "S3 NOT_EXERCISED", r, 0, map[string]string{
			"tie_items_in_cycle": "0", "tie_items_nonzero_split": "0", "tie_items_one_sided": "0",
			"transition_orgs": "1", "transition_rows": "2", "tie_instants_all": "0",
		})
	})

	// Mutants: each adds a row set to the PASS fixture that must not move the three tie_items_* columns.
	t.Run("mutant_tie_outside_window", func(t *testing.T) {
		h.truncate(t, tables...)
		plantPass(card1Org, "gh:fx/r#1", 6)
		cycle(card1Org, "gh:fx/r#2", "2026-08-05 00:00:00", "2026-08-06 00:00:00", "2026-08-07 00:00:00", 18, 6)
		transition(card1Org, "gh:fx/r#2", "2026-08-04 12:00:00.000", 0, "blocked")
		transition(card1Org, "gh:fx/r#2", "2026-08-04 12:00:00.000", 1, "in_progress")
		r := h.run(t, "mutant_tie_outside_window", "S3")
		h.want(t, "S3 mutant_tie_outside_window", r, 0, map[string]string{
			"tie_items_in_cycle": "1", "tie_items_nonzero_split": "1", "tie_items_one_sided": "0",
			"transition_orgs": "1", "transition_rows": "5", "tie_instants_all": "2",
		})
	})

	t.Run("mutant_cycle_before_bound", func(t *testing.T) {
		h.truncate(t, tables...)
		plantPass(card1Org, "gh:fx/r#1", 6)
		cycle(card1Org, "gh:fx/r#3", "2026-08-05 00:00:00", "2026-08-06 00:00:00", "2026-08-01 00:00:00", 18, 6)
		transition(card1Org, "gh:fx/r#3", "2026-08-05 06:00:00.000", 0, "blocked")
		transition(card1Org, "gh:fx/r#3", "2026-08-05 06:00:00.000", 1, "in_progress")
		r := h.run(t, "mutant_cycle_before_bound", "S3")
		h.want(t, "S3 mutant_cycle_before_bound", r, 0, map[string]string{
			"tie_items_in_cycle": "1", "tie_items_nonzero_split": "1", "tie_items_one_sided": "0",
			"transition_orgs": "1", "transition_rows": "5", "tie_instants_all": "2",
		})
	})

	t.Run("mutant_other_org", func(t *testing.T) {
		h.truncate(t, tables...)
		plantPass(card1Org, "gh:fx/r#1", 6)
		plantPass(card1Other, "gh:fx/r#9", 6)
		r := h.run(t, "mutant_other_org", "S3")
		h.want(t, "S3 mutant_other_org", r, 0, map[string]string{
			"tie_items_in_cycle": "1", "tie_items_nonzero_split": "1", "tie_items_one_sided": "0",
			"transition_orgs": "1", "transition_rows": "3", "tie_instants_all": "1",
		})
	})

	t.Run("fire", func(t *testing.T) {
		h.fire(t, "S3", "> 2200000")
	})
}
