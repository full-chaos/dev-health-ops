//go:build integration

package externalrecompute

import (
	"strings"
	"testing"
)

// DO NOT MERGE. Row P12 (CHAOS-14394) of PG-LIVE-2: an older open run that waits in github/medium, never claimed, wake armed,
// and a newer run that finished a github/medium unit while it waited.
func card1PGRow14394(t *testing.T, h *card1PG) {
	const (
		integ  = "c1439400-0000-4000-8000-0000000000a1"
		source = "c1439400-0000-4000-8000-0000000000a2"
		older  = "c1439400-0000-4000-8000-0000000000b1"
		newer  = "c1439400-0000-4000-8000-0000000000b2"
		wake   = "c1439400-0000-4000-8000-0000000000d1"
	)
	tables := []string{"public.organizations", "public.integrations", "public.integration_sources", "public.sync_runs",
		"public.sync_run_units", "public.sync_dispatch_outbox"}
	uid := func(n string) string { return "c1439400-0000-4000-8000-0000000000" + n }
	seed := func(t *testing.T, org string) {
		t.Helper()
		h.exec(t, `INSERT INTO public.integrations (id, org_id, provider, name, config, is_active, created_at, updated_at)
VALUES ($1::uuid, $2, 'github', 'card1-integration', '{}'::json, true, now(), now())`, integ, org)
		h.exec(t, `INSERT INTO public.integration_sources (id, org_id, integration_id, provider, source_type, external_id, name, full_name,
	metadata, is_enabled, discovered_at, last_seen_at)
VALUES ($1::uuid, $2, $3::uuid, 'github', 'repository', 'card1-src', 'card1-src', 'card1-src', '{}'::json, true, now(), now())`, source, org, integ)
	}
	// created is a SQL expression for created_at.
	seedRun := func(t *testing.T, id, org, triggeredBy, mode, status, created string) {
		t.Helper()
		h.exec(t, `INSERT INTO public.sync_runs (id, org_id, integration_id, triggered_by, mode, status, total_units, completed_units, failed_units, created_at)
VALUES ($1::uuid, $2, $3::uuid, $4, $5, $6, 0, 0, 0, `+created+`)`, id, org, integ, triggeredBy, mode, status)
	}
	// updated is a SQL expression for created_at and updated_at.
	seedUnit := func(t *testing.T, id, run, org, cost, status string, attempts int, updated string) {
		t.Helper()
		h.exec(t, `INSERT INTO public.sync_run_units (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key, cost_class, mode,
	status, attempts, created_at, updated_at, lease_expires_at)
VALUES ($1::uuid, $2, $3::uuid, $4::uuid, $5::uuid, 'github', 'prs', $6, 'incremental', $7, $8, `+updated+`, `+updated+`, NULL)`,
			id, org, run, integ, source, cost, status, attempts)
	}
	// due is a SQL expression for available_at; lastError "" = NULL.
	seedWake := func(t *testing.T, org, due, lastError string) {
		t.Helper()
		var errValue any
		if lastError != "" {
			errValue = lastError
		}
		h.exec(t, `INSERT INTO public.sync_dispatch_outbox (id, org_id, sync_run_id, kind, status, available_at, attempts, last_error, created_at, updated_at)
VALUES ($1::uuid, $2, $3::uuid, 'dispatch_sync_run', 'pending', `+due+`, 0, $4, now(), now())`, wake, org, older, errValue)
	}
	type fixture struct {
		olderTrigger, olderMode, olderCreated string
		olderPlanned                          int
		olderClaimed                          bool
		wakeDue, wakeError                    string
		newerOrg, newerCost, newerFinished    string
		newerTrigger, newerMode               string
	}
	base := func() fixture {
		return fixture{
			olderTrigger: "schedule", olderMode: "incremental", olderCreated: "now() - interval '2 hours'",
			olderPlanned: 2, wakeDue: "now() + interval '30 seconds'",
			newerOrg: card1PGOrg, newerCost: "medium", newerTrigger: "schedule", newerMode: "incremental",
			// finished inside the first 600 s of the older run's wait: not counted.
			newerFinished: "now() - interval '115 minutes'",
		}
	}
	plant := func(t *testing.T, f fixture) {
		t.Helper()
		h.truncate(t, tables...)
		h.exec(t, `INSERT INTO public.organizations (id, slug, name) VALUES ($1::uuid, 'card1-synthetic', 'card1 synthetic')`, card1PGOrg)
		seed(t, card1PGOrg)
		seedRun(t, older, card1PGOrg, f.olderTrigger, f.olderMode, "dispatching", f.olderCreated)
		for i := 0; i < f.olderPlanned; i++ {
			seedUnit(t, uid("c"+string(rune('1'+i))), older, card1PGOrg, "medium", "planned", 0, f.olderCreated)
		}
		if f.olderClaimed {
			seedUnit(t, uid("c9"), older, card1PGOrg, "medium", "running", 1, "now() - interval '1 hour'")
		}
		seedWake(t, card1PGOrg, f.wakeDue, f.wakeError)
		seedRun(t, newer, f.newerOrg, f.newerTrigger, f.newerMode, "running", "now() - interval '118 minutes'")
		seedUnit(t, uid("e1"), newer, f.newerOrg, f.newerCost, "success", 1, f.newerFinished)
	}
	check := func(t *testing.T, label string, f fixture, want map[string]string) {
		t.Helper()
		plant(t, f)
		outs := h.run(t, "14394 "+label)
		if len(outs["P12"].rows) != 1 {
			t.Errorf("%s P12: %d row(s), want 1", label, len(outs["P12"].rows))
			return
		}
		want["gate_ok"] = "0"
		h.want(t, label+" P12", outs["P12"], 0, want)
	}
	held := func(stranded, verdict string) map[string]string {
		return map[string]string{"older_never_claimed": "1", "older_out_of_rule": "0", "older_held": "1", "stranded": stranded, "verdict": verdict}
	}
	none := func(neverClaimed, outOfRule string) map[string]string {
		return map[string]string{"older_never_claimed": neverClaimed, "older_out_of_rule": outOfRule, "older_held": "0", "stranded": "0", "verdict": "NOT EXERCISED"}
	}
	late := "now() - interval '10 minutes'"

	t.Run("arm_PASS", func(t *testing.T) { check(t, "arm_PASS", base(), held("0", "PASS")) })
	t.Run("arm_FAIL", func(t *testing.T) {
		f := base()
		f.newerFinished = late
		check(t, "arm_FAIL", f, held("1", "FAIL"))
	})
	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		// The older run had a github/medium unit claimed: it is not a never-claimed run.
		f := base()
		f.olderClaimed = true
		f.newerFinished = late
		check(t, "arm_NOT_EXERCISED", f, none("0", "0"))
	})
	t.Run("mutant_wake_error", func(t *testing.T) {
		f := base()
		f.wakeError = "publish_failed"
		f.newerFinished = late
		check(t, "mutant_wake_error", f, none("0", "0"))
	})
	t.Run("mutant_wake_far", func(t *testing.T) {
		// A wake due 20 min from now is outside the 600 s probe window: the run is not live by it.
		f := base()
		f.wakeDue = "now() + interval '20 minutes'"
		f.newerFinished = late
		check(t, "mutant_wake_far", f, none("0", "0"))
	})
	t.Run("mutant_one_waiting", func(t *testing.T) {
		// 1 waiting medium unit leaves a newer run 1 of the 2 slots: out of rule, not judged.
		f := base()
		f.olderPlanned = 1
		f.newerFinished = late
		check(t, "mutant_one_waiting", f, none("1", "1"))
	})
	t.Run("mutant_young", func(t *testing.T) {
		f := base()
		f.olderCreated = "now() - interval '5 minutes'"
		f.newerFinished = late
		check(t, "mutant_young", f, none("0", "0"))
	})
	t.Run("mutant_backfill_older", func(t *testing.T) {
		// An older backfill run holds back only newer backfill runs.
		f := base()
		f.olderTrigger, f.olderMode = "backfill", "backfill"
		f.newerFinished = late
		check(t, "mutant_backfill_older", f, held("0", "PASS"))
	})
	t.Run("mutant_backfill_both", func(t *testing.T) {
		f := base()
		f.olderTrigger, f.olderMode = "backfill", "backfill"
		f.newerTrigger, f.newerMode = "backfill", "backfill"
		f.newerFinished = late
		check(t, "mutant_backfill_both", f, held("1", "FAIL"))
	})
	t.Run("mutant_before_roll", func(t *testing.T) {
		// Older run waiting since before the roll; the newer unit finished after its 600 s but before the roll.
		f := base()
		f.olderCreated = "timestamptz '2026-08-02 09:00:00+00'"
		f.newerFinished = "timestamptz '2026-08-02 10:00:00+00'"
		check(t, "mutant_before_roll", f, held("0", "PASS"))
	})
	t.Run("mutant_other_org", func(t *testing.T) {
		f := base()
		f.newerOrg = card1PGOther
		f.newerFinished = late
		check(t, "mutant_other_org", f, held("0", "PASS"))
	})
	t.Run("mutant_newer_light", func(t *testing.T) {
		f := base()
		f.newerCost = "light"
		f.newerFinished = late
		check(t, "mutant_newer_light", f, held("0", "PASS"))
	})
	t.Run("fire_G12", func(t *testing.T) {
		plant(t, base())
		outs, err := h.runFile(t, "14394 fire_G12", "<= 1073741824", "<= 0")
		if err == nil || !strings.Contains(err.Error(), "STOP-G12") {
			t.Errorf("fire_G12: err = %v, want STOP-G12", err)
		}
		if _, ok := outs["P11"]; !ok {
			t.Errorf("fire_G12: P11 did not run before the P12 STOP")
		}
	})
}
