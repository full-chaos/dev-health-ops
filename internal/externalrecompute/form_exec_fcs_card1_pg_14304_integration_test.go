//go:build integration

package externalrecompute

import (
	"strings"
	"testing"
)

// DO NOT MERGE. Rows P3..P6 (CHAOS-14304, PG-1-1 shape) of PG-LIVE-1: backfill runs and waiting / active units.
func card1PGRow14304(t *testing.T, h *card1PG) {
	const (
		integ  = "c1140000-0000-4000-8000-0000000000a1"
		source = "c1140000-0000-4000-8000-0000000000a2"
		runA   = "c1140000-0000-4000-8000-0000000000b1"
		runB   = "c1140000-0000-4000-8000-0000000000b2"
	)
	tables := []string{"public.organizations", "public.integrations", "public.integration_sources", "public.sync_runs", "public.sync_run_units"}
	seedOrg := func(t *testing.T) {
		t.Helper()
		h.exec(t, `INSERT INTO public.organizations (id, slug, name) VALUES ($1::uuid, 'card1-synthetic', 'card1 synthetic')`, card1PGOrg)
	}
	seedParents := func(t *testing.T, org string) {
		t.Helper()
		h.exec(t, `INSERT INTO public.integrations (id, org_id, provider, name, config, is_active, created_at, updated_at)
VALUES ($1::uuid, $2, 'github', 'card1-integration', '{}'::json, true, now(), now())`, integ, org)
		h.exec(t, `INSERT INTO public.integration_sources (id, org_id, integration_id, provider, source_type, external_id, name, full_name,
	metadata, is_enabled, discovered_at, last_seen_at)
VALUES ($1::uuid, $2, $3::uuid, 'github', 'repository', 'card1-src', 'card1-src', 'card1-src', '{}'::json, true, now(), now())`, source, org, integ)
	}
	seedRun := func(t *testing.T, id, org, triggeredBy, mode, status string) {
		t.Helper()
		h.exec(t, `INSERT INTO public.sync_runs (id, org_id, integration_id, triggered_by, mode, status, total_units, completed_units, failed_units, created_at)
VALUES ($1::uuid, $2, $3::uuid, $4, $5, $6, 0, 0, 0, now())`, id, org, integ, triggeredBy, mode, status)
	}
	// lease is a SQL expression for lease_expires_at ("NULL" for none).
	seedUnit := func(t *testing.T, id, run, org, provider, cost, status, lease string) {
		t.Helper()
		h.exec(t, `INSERT INTO public.sync_run_units (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key, cost_class, mode,
	status, attempts, created_at, updated_at, lease_expires_at)
VALUES ($1::uuid, $2, $3::uuid, $4::uuid, $5::uuid, $6, 'prs', $7, 'incremental', $8, 0, now(), now(), `+lease+`)`,
			id, org, run, integ, source, provider, cost, status)
	}
	uid := func(n string) string { return "c1140000-0000-4000-8000-0000000000" + n }
	// plant is the PASS fixture for org: open backfill run, 2 planned + 1 running (live lease) github/medium units.
	plant := func(t *testing.T, org string) {
		t.Helper()
		seedParents(t, org)
		seedRun(t, runA, org, "backfill", "backfill", "running")
		seedUnit(t, uid("c1"), runA, org, "github", "medium", "planned", "NULL")
		seedUnit(t, uid("c2"), runA, org, "github", "medium", "planned", "NULL")
		seedUnit(t, uid("c3"), runA, org, "github", "medium", "running", "now() + interval '1 hour'")
	}
	noRows := func(t *testing.T, label string, r card1PGResult) {
		t.Helper()
		if len(r.rows) != 0 {
			t.Errorf("%s: %d row(s) %v, want none", label, len(r.rows), r.rows)
		}
	}

	t.Run("arm_PASS", func(t *testing.T) {
		h.truncate(t, tables...)
		seedOrg(t)
		plant(t, card1PGOrg)
		outs := h.run(t, "14304 arm_PASS")
		h.want(t, "P3", outs["P3"], 0, map[string]string{"backfill_runs_all": "1", "units_all": "3"})
		h.want(t, "P4", outs["P4"], 0, map[string]string{"open_backfill_runs": "1"})
		if len(outs["P5"].rows) != 1 {
			t.Errorf("P5: %d row(s), want 1", len(outs["P5"].rows))
		}
		h.want(t, "P5", outs["P5"], 0, map[string]string{"provider": "github", "cost_class": "medium", "status": "planned", "n": "2"})
		if len(outs["P6"].rows) != 1 {
			t.Errorf("P6: %d row(s), want 1", len(outs["P6"].rows))
		}
		h.want(t, "P6", outs["P6"], 0, map[string]string{"provider": "github", "cost_class": "medium", "active": "1", "active_backfill": "1"})
	})

	t.Run("arm_FAIL", func(t *testing.T) {
		// Waiting backfill units exist but no unit of that provider / cost class is active: P5 has the row, P6 has none.
		h.truncate(t, tables...)
		seedOrg(t)
		seedParents(t, card1PGOrg)
		seedRun(t, runA, card1PGOrg, "backfill", "backfill", "running")
		seedUnit(t, uid("c1"), runA, card1PGOrg, "github", "medium", "planned", "NULL")
		seedUnit(t, uid("c2"), runA, card1PGOrg, "github", "medium", "retrying", "NULL")
		seedUnit(t, uid("c3"), runA, card1PGOrg, "github", "core", "running", "now() + interval '1 hour'")
		outs := h.run(t, "14304 arm_FAIL")
		h.want(t, "P3", outs["P3"], 0, map[string]string{"backfill_runs_all": "1", "units_all": "3"})
		h.want(t, "P4", outs["P4"], 0, map[string]string{"open_backfill_runs": "1"})
		if len(outs["P5"].rows) != 2 {
			t.Errorf("P5: %d row(s), want 2", len(outs["P5"].rows))
		}
		h.want(t, "P5", outs["P5"], 0, map[string]string{"provider": "github", "cost_class": "medium", "status": "planned", "n": "1"})
		h.want(t, "P5", outs["P5"], 1, map[string]string{"provider": "github", "cost_class": "medium", "status": "retrying", "n": "1"})
		noRows(t, "P6", outs["P6"])
	})

	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		h.truncate(t, tables...)
		seedOrg(t)
		seedParents(t, card1PGOrg)
		seedRun(t, runA, card1PGOrg, "backfill", "backfill", "success")
		seedUnit(t, uid("c1"), runA, card1PGOrg, "github", "medium", "success", "NULL")
		seedUnit(t, uid("c2"), runA, card1PGOrg, "github", "medium", "success", "NULL")
		outs := h.run(t, "14304 arm_NOT_EXERCISED")
		h.want(t, "P4", outs["P4"], 0, map[string]string{"open_backfill_runs": "0"})
		noRows(t, "P5", outs["P5"])
		noRows(t, "P6", outs["P6"])
	})

	t.Run("fire_G0_no_org", func(t *testing.T) {
		// No f0f0f0f0 organizations row: G0 STOPs, so the rows never run.
		h.truncate(t, tables...)
		plant(t, card1PGOrg)
		outs, err := h.runFile(t, "14304 fire_G0_no_org")
		if err == nil || !strings.Contains(err.Error(), "STOP-G0") {
			t.Errorf("fire_G0_no_org: err = %v, want STOP-G0", err)
		}
		if _, ok := outs["P3"]; ok {
			t.Errorf("fire_G0_no_org: P3 ran after the G0 STOP")
		}
	})

	t.Run("mutant_org", func(t *testing.T) {
		// The PASS rows under another org are not counted. G0 still needs the card1PGOrg organizations row.
		h.truncate(t, tables...)
		seedOrg(t)
		plant(t, card1PGOther)
		outs := h.run(t, "14304 mutant_org")
		h.want(t, "P3", outs["P3"], 0, map[string]string{"backfill_runs_all": "0", "units_all": "0"})
		h.want(t, "P4", outs["P4"], 0, map[string]string{"open_backfill_runs": "0"})
		noRows(t, "P5", outs["P5"])
		noRows(t, "P6", outs["P6"])
	})

	t.Run("mutant_mode_only", func(t *testing.T) {
		// triggered_by schedule with mode backfill is still a backfill run (the OR arm).
		h.truncate(t, tables...)
		seedOrg(t)
		seedParents(t, card1PGOrg)
		seedRun(t, runA, card1PGOrg, "schedule", "backfill", "running")
		seedUnit(t, uid("c1"), runA, card1PGOrg, "github", "medium", "planned", "NULL")
		outs := h.run(t, "14304 mutant_mode_only")
		h.want(t, "P3", outs["P3"], 0, map[string]string{"backfill_runs_all": "1", "units_all": "1"})
		h.want(t, "P4", outs["P4"], 0, map[string]string{"open_backfill_runs": "1"})
		h.want(t, "P5", outs["P5"], 0, map[string]string{"provider": "github", "cost_class": "medium", "status": "planned", "n": "1"})
	})

	t.Run("mutant_not_backfill", func(t *testing.T) {
		// An open non-backfill run is not counted by P4 / P5.
		h.truncate(t, tables...)
		seedOrg(t)
		seedParents(t, card1PGOrg)
		seedRun(t, runA, card1PGOrg, "schedule", "incremental", "running")
		seedUnit(t, uid("c1"), runA, card1PGOrg, "github", "medium", "planned", "NULL")
		outs := h.run(t, "14304 mutant_not_backfill")
		h.want(t, "P3", outs["P3"], 0, map[string]string{"backfill_runs_all": "0", "units_all": "1"})
		h.want(t, "P4", outs["P4"], 0, map[string]string{"open_backfill_runs": "0"})
		noRows(t, "P5", outs["P5"])
	})

	t.Run("mutant_lease_expired", func(t *testing.T) {
		// A running unit with an expired lease is not active: P6 has no row.
		h.truncate(t, tables...)
		seedOrg(t)
		seedParents(t, card1PGOrg)
		seedRun(t, runA, card1PGOrg, "backfill", "backfill", "running")
		seedUnit(t, uid("c1"), runA, card1PGOrg, "github", "medium", "planned", "NULL")
		seedUnit(t, uid("c2"), runA, card1PGOrg, "github", "medium", "running", "now() - interval '1 hour'")
		outs := h.run(t, "14304 mutant_lease_expired")
		h.want(t, "P5", outs["P5"], 0, map[string]string{"n": "1"})
		noRows(t, "P6", outs["P6"])
	})
}
