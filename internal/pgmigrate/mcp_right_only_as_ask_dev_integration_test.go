//go:build integration

package pgmigrate_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// CHAOS-14922: the read of the organizations whose MCP right exists only as ask_dev (census/mcp_right_only_as_ask_dev.sql) runs
// here on synthetic rows after the real revision 0171. The fixtures hold every source of a class-D grant: an ask_dev row from
// before the copy, one from before the copy that a later write changed, a Stripe-managed license from before the copy, a 0171 copy whose agent_context_runtime row went later, a license JSON written in the Stripe sync's shape
// after the copy, a bundle assign-org grant and an admin grant after the copy (ask_dev override rows), a manual license, plus
// true MCP organizations (agent_context_runtime alone, and both keys) that it must not count. Every proof line is logged.

func TestMCPRightOnlyAsAskDevProofs(t *testing.T) {
	f := newGrantFixture(t)
	statements := mcpOnlyStatements(t)
	var proof []string
	record := func(format string, args ...any) {
		line := fmt.Sprintf(format, args...)
		proof = append(proof, line)
		t.Log("PROOF " + line)
	}
	run := func(name string) []string {
		t.Helper()
		got, err := f.formLines(statements[name])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return got
	}

	// Before the copy.
	f.seed(t, grantOrg{slug: "mo-mcp-both", legacy: "on"})
	f.seed(t, grantOrg{slug: "mo-ask-before", ask: "on"})
	copiedGone := f.seed(t, grantOrg{slug: "mo-copy-legacy-gone", legacy: "on"})
	f.seed(t, grantOrg{slug: "mo-manual-license", licAsk: "true", managedBy: "manual"})
	f.seed(t, grantOrg{slug: "mo-stripe-before", licAsk: "true", managedBy: "stripe"})
	askTouched := f.seed(t, grantOrg{slug: "mo-ask-touched", ask: "on"})
	f.bundle(t, "mo-legacy-bundle", `{"agent_context_runtime": true}`)
	f.bundle(t, "mo-ask-bundle-before", `{"ask_dev": true}`)

	for _, stop := range []struct{ name, text string }{
		{"stmt0", "STOP-G stmt0 m0171=0 flags=2"}, {"stmt1", "STOP-G stmt1 t_rows=0"}, {"stmt2", "STOP-G stmt2 t_rows=0"},
	} {
		if _, err := f.formLines(statements[stop.name]); err == nil || !strings.Contains(err.Error(), stop.text) {
			t.Fatalf("%s before the copy: error %v, want %s", stop.name, err, stop.text)
		}
	}
	record("pre-copy shape: stmt0, stmt1 and stmt2 stop with no 0171 ledger row (STOP-G)")

	if err := f.upgrade(); err != nil {
		t.Fatalf("the copy: %v", err)
	}
	f.requireHead(t)

	// After the copy: the mapped writers' rows, a true MCP organization, and NUL escapes.
	f.exec(t, `DELETE FROM public.org_feature_overrides o USING public.feature_flags fl
WHERE fl.id = o.feature_id AND fl.key = $1 AND o.org_id = $2`, legacyKey, copiedGone)
	f.exec(t, `UPDATE public.org_feature_overrides o SET updated_at = d.applied_at + interval '1 minute'
FROM public.dho_chain_applied d, public.feature_flags fl
WHERE d.revision = $1 AND fl.id = o.feature_id AND fl.key = $2 AND o.org_id = $3`, grantCopyRevision, askKey, askTouched)
	f.seed(t, grantOrg{slug: "mo-mcp-only", legacy: "on"})
	// The Stripe sync's write: features_override rebuilt from the plan's bundle keys, agent_context_runtime stored as ask_dev
	// (billing/subscription.go syncOrgLicense + addBundleFeatureKeys), managed_by stripe, updated_at now().
	f.seed(t, grantOrg{slug: "mo-stripe-sync", license: `{"git_sync": true, "ask_dev": true}`, managedBy: "stripe"})
	f.seed(t, grantOrg{slug: "mo-bundle-assign", ask: "on"})
	f.seed(t, grantOrg{slug: "mo-admin-grant", ask: "on"})
	f.bundle(t, "mo-mapped-bundle", `["git_sync", "ask_dev"]`)
	f.seed(t, grantOrg{slug: "mo-nul-license", license: `{"ask_dev": "a` + nulEscape + `b"}`})
	f.bundle(t, "mo-nul-bundle", `["ask_dev", "a`+nulEscape+`b"]`)

	for _, name := range mcpOnlyNames {
		text := statements[name]
		if strings.Count(text, censusCap) != 1 {
			t.Fatalf("%s holds the cost cap literal %s %d times, want once", name, censusCap, strings.Count(text, censusCap))
		}
		wantText := "STOP-COST-GATE " + name + " bytes="
		if _, err := f.formLines(strings.ReplaceAll(text, censusCap, "0")); err == nil || !strings.Contains(err.Error(), wantText) {
			t.Fatalf("%s with cap 0: error %v, want %s", name, err, wantText)
		}
		run(name)
		record("gate %s fires with cap 0 (%s) and passes with the real cap", name, wantText)
	}

	want := map[string][]string{
		"stmt0": {"G0|cost_gate_ok=0"},
		"stmt1": {
			"M|d_total=8|d_override_after_t=3|d_override_before_t=2|d_license_stripe_after_t=1|d_license_other=2|nul_guarded_orgs=1|dup_license_rows=0|want_org_once=true",
			"I|cand_orgs=10|class_a_mcp_only=1|class_b_both=1|class_d_chat_only=8",
		},
		"stmt2": {"B|bundles_ask_only=2|bundles_ask_only_after_t=1|nul_bundles=1"},
	}
	clean := map[string][]string{}
	for _, name := range mcpOnlyNames {
		clean[name] = run(name)
		if !slices.Equal(clean[name], want[name]) {
			t.Errorf("%s printed\n %s\nwant\n %s", name, strings.Join(clean[name], "\n "), strings.Join(want[name], "\n "))
		}
	}
	record("pass path: stmt1 %s", strings.Join(clean["stmt1"], " / "))
	record("pass path: stmt1 does not count the agent_context_runtime-only org nor the org with both keys")
	record("pass path: stmt2 %s", strings.Join(clean["stmt2"], " / "))

	plants := []struct {
		name, statement, from, to, wantErr string
	}{
		{"drop the after-T test of the ask_dev row", "stmt1", "(ovt.created_at >= t.applied_at OR ovt.updated_at >= t.applied_at)", "false", ""},
		{"read only the created time of the ask_dev row", "stmt1", " OR ovt.updated_at >= t.applied_at", "", ""},
		{"drop the license time test", "stmt1", "lict.updated_at >= t.applied_at", "true", ""},
		{"count the orgs that also hold agent_context_runtime", "stmt1", "WHERE c.ask_ok AND NOT c.leg_ok", "WHERE c.ask_ok", ""},
		{"count the bundles that also hold agent_context_runtime", "stmt2", "has_ask AND NOT has_leg", "has_ask", ""},
		{"drop the bundle time test", "stmt2", "AND b.updated_at >= t.applied_at", "", ""},
		{"drop the license NUL guard", "stmt1", "strpos(l.features_override::text, '" + nulEscape + "') > 0", "false", "unsupported Unicode escape sequence"},
	}
	for _, plant := range plants {
		text := statements[plant.statement]
		if !strings.Contains(text, plant.from) {
			t.Fatalf("plant %q: the %s text does not hold %q", plant.name, plant.statement, plant.from)
		}
		mutated, err := f.formLines(strings.ReplaceAll(text, plant.from, plant.to))
		if err != nil && plant.wantErr != "" && strings.Contains(err.Error(), plant.wantErr) {
			record("plant %q makes the %s statement fail (%s): the guard keeps it from running", plant.name, plant.statement, plant.wantErr)
			continue
		}
		if err != nil {
			t.Fatalf("plant %q: %v", plant.name, err)
		}
		if slices.Equal(mutated, clean[plant.statement]) {
			t.Errorf("plant %q did not move the %s output: %v", plant.name, plant.statement, mutated)
			continue
		}
		record("plant %q moves the %s output", plant.name, plant.statement)
	}

	expectedProof := []string{"pre-copy shape"}
	for _, name := range mcpOnlyNames {
		expectedProof = append(expectedProof, "gate "+name+" fires")
	}
	expectedProof = append(expectedProof, "pass path: stmt1 M|", "pass path: stmt1 does not count", "pass path: stmt2 B|")
	for _, plant := range plants {
		expectedProof = append(expectedProof, fmt.Sprintf("plant %q", plant.name))
	}
	for _, expected := range expectedProof {
		if !slices.ContainsFunc(proof, func(line string) bool { return strings.Contains(line, expected) }) {
			t.Errorf("proof line %q is missing", expected)
		}
	}
}
