//go:build integration

package externalrecompute

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

const (
	card1PGOrg2   = "f0f0f0f0-c4d1-4000-8000-000000000003"
	card1PGRunA   = "00000000-0000-4000-8000-00000000c101"
	card1PGRunB   = "00000000-0000-4000-8000-00000000c102"
	card1PGIntA   = "00000000-0000-4000-8000-00000000c111"
	card1PGIntB   = "00000000-0000-4000-8000-00000000c112"
	card1PGUnitA  = "00000000-0000-4000-8000-00000000c121"
	card1PGSrcA   = "00000000-0000-4000-8000-00000000c131"
	card1PGSrcB   = "00000000-0000-4000-8000-00000000c132"
	card1PGGateTx = "STOP-G0"
)

// card1PGGateTables are the fixture tables the P0 / P1 arms use.
var card1PGGateTables = []string{"organizations", "sync_runs", "sync_run_units", "integration_sources", "integrations"}

// card1PGGateReset empties the fixture tables.
func card1PGGateReset(t *testing.T, h *card1PG) {
	t.Helper()
	h.truncate(t, card1PGGateTables...)
}

// card1PGGateSeedAll seeds one org, one run and one unit, so every cap table has a non-zero heap.
func card1PGGateSeedAll(t *testing.T, h *card1PG) {
	t.Helper()
	pgseed.Org(h.ctx, t, h.pool, card1PGOrg, "free")
	pgseed.InsertSyncRunUnit(h.ctx, t, h.pool, pgseed.SyncRunUnit{
		ID: card1PGUnitA, RunID: card1PGRunA, OrgID: card1PGOrg, IntegrationID: card1PGIntA, SourceID: card1PGSrcA,
		Status: "planned",
	})
}

func card1PGRowGate(t *testing.T, h *card1PG) {
	t.Run("arm_PASS", func(t *testing.T) {
		card1PGGateReset(t, h)
		pgseed.Org(h.ctx, t, h.pool, card1PGOrg, "free")
		outs := h.run(t, "g0_pass")
		h.want(t, "P0 pass", outs["P0"], 0, map[string]string{"orgs_matched": "1", "tables_found": "3", "cost_gate_ok": "0"})
	})
	fire := func(name, old, next string) {
		t.Run(name, func(t *testing.T) {
			card1PGGateReset(t, h)
			card1PGGateSeedAll(t, h)
			_, err := h.runFile(t, name, old, next)
			if err == nil || !strings.Contains(err.Error(), card1PGGateTx) {
				t.Errorf("%s: err = %v, want %s", name, err, card1PGGateTx)
			}
		})
	}
	fire("fire_units", "g.units_bytes <= 2147483648", "g.units_bytes <= 0")
	fire("fire_runs", "g.runs_bytes <= 536870912", "g.runs_bytes <= 0")
	fire("fire_orgs_bytes", "g.orgs_bytes <= 268435456", "g.orgs_bytes <= 0")
	t.Run("arm_no_org", func(t *testing.T) {
		card1PGGateReset(t, h)
		_, err := h.runFile(t, "g0_no_org")
		if err == nil || !strings.Contains(err.Error(), card1PGGateTx) {
			t.Errorf("no org: err = %v, want %s", err, card1PGGateTx)
		}
	})
	t.Run("arm_two_orgs", func(t *testing.T) {
		card1PGGateReset(t, h)
		pgseed.Org(h.ctx, t, h.pool, card1PGOrg, "free")
		pgseed.Org(h.ctx, t, h.pool, card1PGOrg2, "free")
		_, err := h.runFile(t, "g0_two_orgs")
		if err == nil || !strings.Contains(err.Error(), card1PGGateTx) {
			t.Errorf("two orgs: err = %v, want %s", err, card1PGGateTx)
		}
	})
	t.Run("arm_P1_orgs_1", func(t *testing.T) {
		card1PGGateReset(t, h)
		pgseed.Org(h.ctx, t, h.pool, card1PGOrg, "free")
		pgseed.EnsureSyncRun(h.ctx, t, h.pool, pgseed.SyncRun{ID: card1PGRunA, OrgID: card1PGOrg, IntegrationID: card1PGIntA})
		outs := h.run(t, "p1_orgs_1")
		h.want(t, "P1 one org", outs["P1"], 0, map[string]string{"orgs": "1"})
	})
	t.Run("arm_P1_orgs_2", func(t *testing.T) {
		card1PGGateReset(t, h)
		pgseed.Org(h.ctx, t, h.pool, card1PGOrg, "free")
		pgseed.EnsureSyncRun(h.ctx, t, h.pool, pgseed.SyncRun{ID: card1PGRunA, OrgID: card1PGOrg, IntegrationID: card1PGIntA})
		// the second f0f0f0f0 org is NOT in organizations: sync_runs / integrations carry no org FK.
		pgseed.EnsureSyncRun(h.ctx, t, h.pool, pgseed.SyncRun{ID: card1PGRunB, OrgID: card1PGOrg2, IntegrationID: card1PGIntB})
		outs := h.run(t, "p1_orgs_2")
		h.want(t, "P1 two orgs", outs["P1"], 0, map[string]string{"orgs": "2"})
	})
}
