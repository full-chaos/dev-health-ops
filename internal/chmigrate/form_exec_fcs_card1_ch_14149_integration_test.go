//go:build integration

package chmigrate_test

import (
	"fmt"
	"testing"
)

const (
	c14149RepoR = "11111111-c4d1-4000-8000-0000000000a1"
	c14149Attr  = "work_item_team_attributions"
	c14149Link  = "work_graph_issue_pr"
)

// c14149Attribution plants one repo_ownership attribution row (evidence names repo, pr, tier; pr 0 = no pr token).
func c14149Attribution(t *testing.T, h *card1CH, org, item string, primary int, pr int, tier, at string) {
	t.Helper()
	evidence := fmt.Sprintf("repo_ownership=%s;tier=%s", c14149RepoR, tier)
	if pr > 0 {
		evidence = fmt.Sprintf("repo_ownership=%s;work_graph_issue_pr=%d;tier=%s", c14149RepoR, pr, tier)
	}
	h.exec(t, fmt.Sprintf("INSERT INTO work_item_team_attributions (org_id, repo_id, work_item_id, provider, team_id, team_name, source, is_primary, confidence, evidence, computed_at) "+
		"VALUES ('%s', '%s', '%s', 'github', 'team-a', 'Team A', 'repo_ownership', %d, 'high', '%s', '%s')",
		org, c14149RepoR, item, primary, evidence, at))
}

// c14149LinkRow plants one work_graph_issue_pr link (version_rank is MATERIALIZED).
func c14149LinkRow(t *testing.T, h *card1CH, org, item string, pr int, provenance string) {
	t.Helper()
	h.exec(t, fmt.Sprintf("INSERT INTO work_graph_issue_pr (repo_id, work_item_id, pr_number, confidence, provenance, evidence, last_synced, org_id) "+
		"VALUES ('%s', '%s', %d, 1.0, '%s', 'syn', '2026-08-05 10:00:00.000', '%s')",
		c14149RepoR, item, pr, provenance, org))
}

func c14149Plant(t *testing.T, h *card1CH, org string, withFail bool) {
	t.Helper()
	c14149Attribution(t, h, org, "gh:syn/a#1", 1, 7, "native", "2026-08-05 10:00:00.000")
	c14149LinkRow(t, h, org, "gh:syn/a#1", 7, "native")
	if !withFail {
		return
	}
	// gone: primary, named link missing
	c14149Attribution(t, h, org, "gh:syn/g#1", 1, 7, "native", "2026-08-03 10:00:00.000")
	// below best tier: named heuristic link exists, a native link for another pr exists
	c14149Attribution(t, h, org, "gh:syn/b#1", 1, 8, "heuristic", "2026-08-05 10:00:00.000")
	c14149LinkRow(t, h, org, "gh:syn/b#1", 8, "heuristic")
	c14149LinkRow(t, h, org, "gh:syn/b#1", 9, "native")
	// tier changed: named native, stored link explicit_text and the only link
	c14149Attribution(t, h, org, "gh:syn/t#1", 1, 7, "native", "2026-08-05 10:00:00.000")
	c14149LinkRow(t, h, org, "gh:syn/t#1", 7, "explicit_text")
	// stale co-owner: is_primary 2, link gone
	c14149Attribution(t, h, org, "gh:syn/c#1", 2, 7, "native", "2026-08-09 10:00:00.000")
}

func card1CHRow14149(t *testing.T, h *card1CH) {
	t.Run("arm_PASS", func(t *testing.T) {
		h.truncate(t, c14149Attr, c14149Link)
		c14149Plant(t, h, card1Org, false)
		r4 := h.run(t, "arm_PASS", "S4")
		h.want(t, "arm_PASS S4", r4, 0, map[string]string{"orgs": "1", "org_rows": "1"})
		r := h.run(t, "arm_PASS", "S5")
		h.want(t, "arm_PASS S5", r, 0, map[string]string{
			"issues_primary_from_link":           "1",
			"primary_named_link_gone":            "0",
			"primary_no_link_at_all_now":         "0",
			"primary_named_link_below_best_tier": "0",
			"primary_named_link_tier_changed":    "0",
			"coowner_named_link_stale":           "0",
			"stale_oldest_row_day":               "1970-01-01",
			"stale_newest_row_day":               "1970-01-01",
		})
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		h.truncate(t, c14149Attr, c14149Link)
		c14149Plant(t, h, card1Org, true)
		r4 := h.run(t, "arm_FAIL", "S4")
		h.want(t, "arm_FAIL S4", r4, 0, map[string]string{"orgs": "1", "org_rows": "5"})
		r := h.run(t, "arm_FAIL", "S5")
		h.want(t, "arm_FAIL S5", r, 0, map[string]string{
			"issues_primary_from_link":           "4",
			"primary_named_link_gone":            "1",
			"primary_no_link_at_all_now":         "1",
			"primary_named_link_below_best_tier": "1",
			"primary_named_link_tier_changed":    "1",
			"coowner_named_link_stale":           "1",
			"stale_oldest_row_day":               "2026-08-03",
			"stale_newest_row_day":               "2026-08-09",
		})
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		h.truncate(t, c14149Attr, c14149Link)
		c14149Attribution(t, h, card1Org, "gh:syn/n#1", 1, 0, "native", "2026-08-05 10:00:00.000")
		c14149Attribution(t, h, card1Org, "gh:syn/n#2", 2, 0, "heuristic", "2026-08-05 10:00:00.000")
		r := h.run(t, "arm_NOT_EXERCISED", "S5")
		h.want(t, "arm_NOT_EXERCISED S5", r, 0, map[string]string{
			"issues_primary_from_link":           "0",
			"primary_named_link_gone":            "0",
			"primary_named_link_below_best_tier": "0",
			"primary_named_link_tier_changed":    "0",
			"coowner_named_link_stale":           "0",
		})
	})
	t.Run("mutant_org", func(t *testing.T) {
		h.truncate(t, c14149Attr, c14149Link)
		c14149Plant(t, h, card1Other, true)
		r4 := h.run(t, "mutant_org", "S4")
		h.want(t, "mutant_org S4", r4, 0, map[string]string{"orgs": "0", "org_rows": "0"})
		r := h.run(t, "mutant_org", "S5")
		h.want(t, "mutant_org S5", r, 0, map[string]string{
			"issues_primary_from_link":           "0",
			"primary_named_link_gone":            "0",
			"primary_named_link_below_best_tier": "0",
			"primary_named_link_tier_changed":    "0",
			"coowner_named_link_stale":           "0",
		})
	})
	t.Run("fire", func(t *testing.T) {
		h.fire(t, "S4", "> 2400000")
		h.fire(t, "S5", "> 2400000")
	})
}
