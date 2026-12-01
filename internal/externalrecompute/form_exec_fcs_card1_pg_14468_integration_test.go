//go:build integration

package externalrecompute

import "testing"

// DO NOT MERGE. Rows P7 (control) and P8 (verdict) of PG-LIVE-1 (CHAOS-14468). Synthetic ids only.

const (
	card1R14468Integration = "c1a00000-1446-4000-8000-0000000000a1"
	card1R14468Source      = "c1a00000-1446-4000-8000-0000000000b1"
	card1R14468Run         = "c1a00000-1446-4000-8000-000000000c01"
	card1R14468L1          = "c1a00000-1446-4000-8000-000000000001"
	card1R14468L2          = "c1a00000-1446-4000-8000-000000000002"
	card1R14468Short       = "c1a00000-1446-4000-8000-000000000003"
)

type card1R14468Unit struct {
	id, dataset, updatedAt string
	duration               int
}

// card1R14468Seed plants the org row, one integration, one source, one run (triggered_by schedule) and the units, all under org.
func card1R14468Seed(t *testing.T, h *card1PG, org, runCreated string, units ...card1R14468Unit) {
	t.Helper()
	h.truncate(t, "public.sync_run_units", "public.sync_runs", "public.integration_sources", "public.integrations", "public.organizations")
	h.exec(t, "INSERT INTO public.organizations (id, slug, name) VALUES ($1::uuid, 'card1-14468', 'card1-14468')", card1PGOrg)
	h.exec(t, "INSERT INTO public.integrations (id, org_id, provider, name, config, is_active, created_at, updated_at) "+
		"VALUES ($1::uuid, $2, 'github', 'card1', '{}'::json, true, now(), now())", card1R14468Integration, org)
	h.exec(t, "INSERT INTO public.integration_sources (id, org_id, integration_id, provider, source_type, external_id, name, full_name, metadata, is_enabled, discovered_at, last_seen_at) "+
		"VALUES ($1::uuid, $2, $3::uuid, 'github', 'repo', 'card1-ext', 'card1', 'card1/card1', '{}'::json, true, now(), now())",
		card1R14468Source, org, card1R14468Integration)
	h.exec(t, "INSERT INTO public.sync_runs (id, org_id, integration_id, triggered_by, mode, status, total_units, completed_units, failed_units, created_at) "+
		"VALUES ($1::uuid, $2, $3::uuid, 'schedule', 'incremental', 'success', $4, $4, 0, $5::timestamptz)",
		card1R14468Run, org, card1R14468Integration, len(units), runCreated)
	for _, u := range units {
		h.exec(t, "INSERT INTO public.sync_run_units (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key, cost_class, mode, status, attempts, duration_seconds, created_at, updated_at) "+
			"VALUES ($1::uuid, $2, $3::uuid, $4::uuid, $5::uuid, 'github', $6, 'medium', 'incremental', 'success', 1, $7, $8::timestamptz, $8::timestamptz)",
			u.id, org, card1R14468Run, card1R14468Integration, card1R14468Source, u.dataset, u.duration, u.updatedAt)
	}
}

func card1R14468Pair(shortUpdated string) []card1R14468Unit {
	return []card1R14468Unit{
		{card1R14468L1, "cicd", "2026-08-03 10:00:00+00", 3600},
		{card1R14468L2, "cicd", "2026-08-03 10:30:00+00", 3600},
		{card1R14468Short, "prs", shortUpdated, 60},
	}
}

func card1PGRow14468(t *testing.T, h *card1PG) {
	const created = "2026-08-03 00:00:00+00"
	t.Run("arm_PASS", func(t *testing.T) {
		card1R14468Seed(t, h, card1PGOrg, created, card1R14468Pair("2026-08-03 09:00:00+00")...)
		outs := h.run(t, "14468 arm_PASS")
		h.want(t, "P7 arm_PASS", outs["P7"], 0, map[string]string{"runs_n": "1", "long_n": "2", "short_n": "1"})
		h.want(t, "P8 arm_PASS", outs["P8"], 0, map[string]string{"n_long": "2", "n_short": "1", "n_short_behind_2_long": "1", "n_strict": "1", "verdict": "PASS"})
	})
	t.Run("arm_FAIL", func(t *testing.T) {
		card1R14468Seed(t, h, card1PGOrg, created, card1R14468Pair("2026-08-03 11:00:00+00")...)
		outs := h.run(t, "14468 arm_FAIL")
		h.want(t, "P7 arm_FAIL", outs["P7"], 0, map[string]string{"runs_n": "1", "long_n": "2", "short_n": "1"})
		h.want(t, "P8 arm_FAIL", outs["P8"], 0, map[string]string{"n_long": "2", "n_short": "1", "n_short_behind_2_long": "1", "n_strict": "0", "verdict": "FAIL"})
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		card1R14468Seed(t, h, card1PGOrg, created,
			card1R14468Unit{card1R14468L1, "cicd", "2026-08-03 10:00:00+00", 3600},
			card1R14468Unit{card1R14468Short, "prs", "2026-08-03 09:00:00+00", 60})
		outs := h.run(t, "14468 arm_NOT_EXERCISED")
		h.want(t, "P7 arm_NOT_EXERCISED", outs["P7"], 0, map[string]string{"runs_n": "1", "long_n": "1", "short_n": "1"})
		h.want(t, "P8 arm_NOT_EXERCISED", outs["P8"], 0, map[string]string{"n_long": "1", "n_short": "1", "n_short_behind_2_long": "0", "verdict": "NOT EXERCISED"})
	})
	t.Run("mutant_window", func(t *testing.T) {
		card1R14468Seed(t, h, card1PGOrg, "2026-08-02 10:59:00+00", card1R14468Pair("2026-08-03 09:00:00+00")...)
		outs := h.run(t, "14468 mutant_window")
		h.want(t, "P7 mutant_window", outs["P7"], 0, map[string]string{"runs_n": "0", "long_n": "0", "short_n": "0"})
		if n := len(outs["P8"].rows); n != 0 {
			t.Errorf("P8 mutant_window: %d row(s), want 0", n)
		}
	})
	t.Run("mutant_org", func(t *testing.T) {
		card1R14468Seed(t, h, card1PGOther, created, card1R14468Pair("2026-08-03 09:00:00+00")...)
		outs := h.run(t, "14468 mutant_org")
		h.want(t, "P7 mutant_org", outs["P7"], 0, map[string]string{"runs_n": "0", "long_n": "0", "short_n": "0"})
		if n := len(outs["P8"].rows); n != 0 {
			t.Errorf("P8 mutant_org: %d row(s), want 0", n)
		}
	})
}
