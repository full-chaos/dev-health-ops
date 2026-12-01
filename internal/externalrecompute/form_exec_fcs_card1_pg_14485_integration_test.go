//go:build integration

package externalrecompute

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

// DO NOT MERGE. Fixtures and arms for P9 (control), P10 (verdict per residual pair) and P11 (INFO) of PG-LIVE-1.
// Every id is synthetic.

type card1Unit14485 struct {
	src     string // 8 hex chars: a1a1a1a1 or b2b2b2b2
	org     string
	since   string
	before  string
	status  string
	result  string // "" = SQL NULL
	created string
	trigger string
	dataset string
}

func card1PGRow14485(t *testing.T, h *card1PG) {
	tables := []string{"public.sync_run_units", "public.sync_runs", "public.integration_sources", "public.integrations", "public.organizations"}
	days := []string{"2026-05-31", "2026-06-04", "2026-06-05", "2026-06-06", "2026-06-12", "2026-06-29", "2026-07-14", "2026-07-15",
		"2026-07-16", "2026-07-17", "2026-07-29", "2026-07-30", "2026-07-31"}
	mustTime := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	srcID := func(src string) string { return src + "-c4d1-4000-8000-000000000001" }
	seq := 0
	uid := func(kind int) string {
		seq++
		return fmt.Sprintf("d0d0d0d0-%04d-4000-8000-%012d", kind, seq)
	}
	// seed truncates, plants the organization row (unless noOrg) and one run + unit per entry of units.
	seed := func(t *testing.T, units []card1Unit14485) {
		t.Helper()
		h.truncate(t, tables...)
		seq = 0
		h.exec(t, "INSERT INTO public.organizations (id, slug, name) VALUES ($1, 'card1-main', 'card1 main')", card1PGOrg)
		integ := map[string]string{}
		sources := map[string]bool{}
		for _, u := range units {
			if u.org == "" {
				u.org = card1PGOrg
			}
			if u.created == "" {
				u.created = "2026-08-02T11:00:00Z"
			}
			if u.trigger == "" {
				u.trigger = "backfill"
			}
			if u.dataset == "" {
				u.dataset = "cicd"
			}
			if _, ok := integ[u.org]; !ok {
				integ[u.org] = uid(1)
				h.exec(t, "INSERT INTO public.integrations (id, org_id, provider, name, config, is_active, created_at, updated_at) VALUES ($1, $2, 'github', 'card1', '{}'::json, true, now(), now())", integ[u.org], u.org)
			}
			sk := u.org + u.src
			if !sources[sk] {
				sources[sk] = true
				h.exec(t, "INSERT INTO public.integration_sources (id, org_id, integration_id, provider, source_type, external_id, name, full_name, metadata, is_enabled, discovered_at, last_seen_at) VALUES ($1, $2, $3, 'github', 'repo', $4, 'card1', 'card1', '{}'::json, true, now(), now())",
					srcID(u.src)[:len(srcID(u.src))-1]+map[string]string{card1PGOrg: "1", card1PGOther: "2"}[u.org], u.org, integ[u.org], "ext-"+u.src+"-"+u.org)
			}
			srcUUID := srcID(u.src)[:len(srcID(u.src))-1] + map[string]string{card1PGOrg: "1", card1PGOther: "2"}[u.org]
			runID := uid(2)
			created := mustTime(u.created)
			h.exec(t, "INSERT INTO public.sync_runs (id, org_id, integration_id, triggered_by, mode, status, total_units, completed_units, failed_units, created_at) VALUES ($1, $2, $3, $4, 'backfill', 'success', 1, 1, 0, $5)",
				runID, u.org, integ[u.org], u.trigger, created)
			var res any
			if u.result != "" {
				res = u.result
			}
			h.exec(t, "INSERT INTO public.sync_run_units (id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key, cost_class, mode, since_at, before_at, status, attempts, result, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, 'github', $6, 'medium', 'backfill', $7, $8, $9, 1, $10::json, $11, $11)",
				uid(3), u.org, runID, integ[u.org], srcUUID, u.dataset, mustTime(u.since), mustTime(u.before), u.status, res, created)
		}
	}
	a1 := func(result string) card1Unit14485 {
		return card1Unit14485{src: "a1a1a1a1", since: "2026-05-01T00:00:00Z", before: "2026-08-01T00:00:00Z", status: "success", result: result}
	}
	b2 := func(result string) card1Unit14485 {
		return card1Unit14485{src: "b2b2b2b2", since: "2026-07-31T00:00:00Z", before: "2026-08-01T00:00:00Z", status: "success", result: result}
	}
	// pairs checks the 14 P10 rows (13 a1 rows in day order, then the b2 row).
	pairs := func(t *testing.T, label string, r card1PGResult, a1Want, b2Want map[string]string) {
		t.Helper()
		if len(r.rows) != 14 {
			t.Fatalf("%s: P10 has %d rows, want 14", label, len(r.rows))
		}
		for i, d := range days {
			w := map[string]string{"src8": "a1a1a1a1", "day": d}
			for k, v := range a1Want {
				w[k] = v
			}
			h.want(t, fmt.Sprintf("%s a1 %s", label, d), r, i, w)
		}
		w := map[string]string{"src8": "b2b2b2b2", "day": "2026-07-31"}
		for k, v := range b2Want {
			w[k] = v
		}
		h.want(t, label+" b2", r, 13, w)
	}
	noStoredText := func(t *testing.T, label string, outs map[string]card1PGResult) {
		t.Helper()
		for id, r := range outs {
			for _, row := range r.rows {
				for _, cell := range row {
					if strings.Contains(cell, "u0000") || strings.Contains(cell, "\\u") {
						t.Errorf("%s %s: an out cell holds the stored text: %s", label, id, cell)
					}
				}
			}
		}
	}

	t.Run("arm_PASS", func(t *testing.T) {
		seed(t, []card1Unit14485{a1("{}"), b2(`{"incomplete":[]}`)})
		outs := h.run(t, "14485 arm_PASS")
		n, err := strconv.Atoi(outs["P9"].cell("backfill_units_since_1120"))
		if err != nil || n < 2 {
			t.Errorf("P9 backfill_units_since_1120 = %q, want >= 2", outs["P9"].cell("backfill_units_since_1120"))
		}
		ok := map[string]string{"n_success": "1", "n_failed": "0", "n_open": "0", "n_incomplete": "0", "n_unreadable": "0", "verdict": "PASS"}
		pairs(t, "arm_PASS P10", outs["P10"], ok, ok)
		if len(outs["P11"].rows) != 0 {
			t.Errorf("arm_PASS P11 rows = %d, want 0", len(outs["P11"].rows))
		}
	})

	t.Run("arm_FAIL", func(t *testing.T) {
		seed(t, []card1Unit14485{
			a1(`{"incomplete":[{"component":"artifact_inventory","cause":"page_budget_exhausted","count":1}]}`), b2("{}")})
		outs := h.run(t, "14485 arm_FAIL")
		pairs(t, "arm_FAIL P10", outs["P10"],
			map[string]string{"n_success": "1", "n_incomplete": "1", "n_unreadable": "0", "verdict": "FAIL"},
			map[string]string{"n_success": "1", "n_incomplete": "0", "n_unreadable": "0", "verdict": "FAIL"})
		if len(outs["P11"].rows) != 1 {
			t.Fatalf("arm_FAIL P11 rows = %d, want 1", len(outs["P11"].rows))
		}
		h.want(t, "arm_FAIL P11", outs["P11"], 0, map[string]string{"src8": "a1a1a1a1", "since_day": "2026-05-01", "units": "1"})
	})

	t.Run("arm_unreadable", func(t *testing.T) {
		bs := string(rune(92))
		seed(t, []card1Unit14485{a1(`{"x":"a` + bs + `u0000b"}`), b2("{}")})
		outs := h.run(t, "14485 arm_unreadable")
		pairs(t, "arm_unreadable P10", outs["P10"],
			map[string]string{"n_success": "1", "n_incomplete": "0", "n_unreadable": "1", "verdict": "FAIL"},
			map[string]string{"n_success": "1", "n_incomplete": "0", "n_unreadable": "0", "verdict": "FAIL"})
		if len(outs["P11"].rows) != 0 {
			t.Errorf("arm_unreadable P11 rows = %d, want 0", len(outs["P11"].rows))
		}
		noStoredText(t, "arm_unreadable", outs)
	})

	t.Run("arm_NOT_EXERCISED", func(t *testing.T) {
		seed(t, []card1Unit14485{a1("{}")})
		outs := h.run(t, "14485 arm_NOT_EXERCISED")
		pairs(t, "arm_NOT_EXERCISED P10", outs["P10"],
			map[string]string{"n_success": "1", "n_incomplete": "0", "n_unreadable": "0", "verdict": "NOT EXERCISED"},
			map[string]string{"n_success": "0", "n_incomplete": "0", "n_unreadable": "0", "verdict": "NOT EXERCISED"})
	})

	t.Run("fire_other_cause", func(t *testing.T) {
		// incomplete with another cause: P10 FAIL (any incomplete entry), P11 INFO empty (cause filter).
		seed(t, []card1Unit14485{a1(`{"incomplete":[{"component":"artifact_inventory","cause":"other_cause","count":1}]}`), b2("{}")})
		outs := h.run(t, "14485 fire_other_cause")
		pairs(t, "fire_other_cause P10", outs["P10"],
			map[string]string{"n_incomplete": "1", "verdict": "FAIL"}, map[string]string{"n_incomplete": "0", "verdict": "FAIL"})
		if len(outs["P11"].rows) != 0 {
			t.Errorf("fire_other_cause P11 rows = %d, want 0", len(outs["P11"].rows))
		}
	})

	t.Run("fire_failed_unit", func(t *testing.T) {
		u := b2("{}")
		u.status = "failed"
		seed(t, []card1Unit14485{a1("{}"), u})
		outs := h.run(t, "14485 fire_failed_unit")
		pairs(t, "fire_failed_unit P10", outs["P10"],
			map[string]string{"n_success": "1", "verdict": "NOT EXERCISED"},
			map[string]string{"n_success": "0", "n_failed": "1", "verdict": "NOT EXERCISED"})
	})

	t.Run("fire_created_before_cut", func(t *testing.T) {
		// created_at before 2026-08-02 10:30: P10 skips both units, P9 (bound 2026-07-31) counts both.
		u1, u2 := a1("{}"), b2("{}")
		u1.created, u2.created = "2026-08-02T10:00:00Z", "2026-08-02T10:00:00Z"
		seed(t, []card1Unit14485{u1, u2})
		outs := h.run(t, "14485 fire_created_before_cut")
		h.want(t, "fire_created_before_cut P9", outs["P9"], 0, map[string]string{"backfill_units_since_1120": "2"})
		pairs(t, "fire_created_before_cut P10", outs["P10"],
			map[string]string{"n_success": "0", "verdict": "NOT EXERCISED"}, map[string]string{"n_success": "0", "verdict": "NOT EXERCISED"})
	})

	t.Run("mutant_org", func(t *testing.T) {
		u1, u2 := a1("{}"), b2("{}")
		u1.org, u2.org = card1PGOther, card1PGOther
		seed(t, []card1Unit14485{u1, u2})
		outs := h.run(t, "14485 mutant_org")
		h.want(t, "mutant_org P9", outs["P9"], 0, map[string]string{"backfill_units_since_1120": "0"})
		pairs(t, "mutant_org P10", outs["P10"],
			map[string]string{"n_success": "0", "verdict": "NOT EXERCISED"}, map[string]string{"n_success": "0", "verdict": "NOT EXERCISED"})
	})

	t.Run("mutant_trigger", func(t *testing.T) {
		u1, u2 := a1("{}"), b2("{}")
		u1.trigger, u2.trigger = "schedule", "schedule"
		seed(t, []card1Unit14485{u1, u2})
		outs := h.run(t, "14485 mutant_trigger")
		h.want(t, "mutant_trigger P9", outs["P9"], 0, map[string]string{"backfill_units_since_1120": "0"})
		pairs(t, "mutant_trigger P10", outs["P10"],
			map[string]string{"n_success": "0", "verdict": "NOT EXERCISED"}, map[string]string{"n_success": "0", "verdict": "NOT EXERCISED"})
	})

	t.Run("mutant_window", func(t *testing.T) {
		// before_at 1 s short of the end of 2026-07-31: the 07-31 rows miss the unit.
		u1, u2 := a1("{}"), b2("{}")
		u1.before, u2.before = "2026-07-31T23:59:59Z", "2026-07-31T23:59:59Z"
		seed(t, []card1Unit14485{u1, u2})
		outs := h.run(t, "14485 mutant_window")
		r := outs["P10"]
		if len(r.rows) != 14 {
			t.Fatalf("mutant_window P10 rows = %d, want 14", len(r.rows))
		}
		h.want(t, "mutant_window a1 07-30", r, 11, map[string]string{"day": "2026-07-30", "n_success": "1"})
		h.want(t, "mutant_window a1 07-31", r, 12, map[string]string{"day": "2026-07-31", "n_success": "0", "verdict": "NOT EXERCISED"})
		h.want(t, "mutant_window b2", r, 13, map[string]string{"n_success": "0", "verdict": "NOT EXERCISED"})
	})
}
