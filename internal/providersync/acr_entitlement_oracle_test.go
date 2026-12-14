package providersync

import (
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
)

// acrEntitlementDecisionForOracle is providersync/incident_entitlement_oracle_test.go's
// twin for the licensing package's agent_context_runtime decision
// (internal/api/licensing). It lives in this package (not
// internal/api/licensing) so it can reuse compareRowsAgainstPythonOracle and
// the shellout-to-Python plumbing this package already built for the SAME
// underlying Python function (feature_policy.decide_feature).
//
// canonicalIncidentFeatureDecision (this package) and licensing.Decision are
// different, independently-defined types on purpose: the two pairs decide
// different feature keys that the frozen build split by
// EXPLICIT_PURCHASE_FEATURES membership, and sharing a decision TYPE across them would invite silently
// reusing one key's oracle cases for the other's tail branch, which is
// exactly the difference this pair exists to prove.
type acrEntitlementDecisionForOracle struct {
	FeatureKey string          `json:"feature_key"`
	Allowed    bool            `json:"allowed"`
	Reason     string          `json:"reason"`
	ExpiresAt  *time.Time      `json:"expires_at"`
	Config     *map[string]any `json:"config"`
}

func buildAcrEntitlementDecisionForOracle(
	t *testing.T, input map[string]any,
) acrEntitlementDecisionForOracle {
	t.Helper()
	state := licensing.State{
		Registered: input["registered"].(bool), GloballyEnabled: input["globally_enabled"].(bool),
		MinTier: input["min_tier"].(string), OrgTier: input["org_tier"].(string),
		EvaluatedAt: time.Date(2026, 7, 23, 12, 30, 0, 0, time.UTC),
	}
	if raw := input["org_override"]; raw != nil {
		value := raw.(map[string]any)
		state.OrgOverride = &licensing.Override{Enabled: value["enabled"].(bool)}
		if encoded, ok := value["expires_at"].(string); ok && encoded != "" {
			parsed, err := time.Parse(time.RFC3339Nano, encoded)
			if err != nil {
				t.Fatal(err)
			}
			state.OrgOverride.ExpiresAt = &parsed
		}
	}
	if raw := input["license_override"]; raw != nil {
		value := raw.(bool)
		state.LicenseOverride = &value
	}
	decision := licensing.Decide("agent_context_runtime", state)
	return acrEntitlementDecisionForOracle{
		FeatureKey: decision.FeatureKey, Allowed: decision.Allowed, Reason: decision.Reason,
	}
}

func acrEntitlementOracleCases() []oracleCase {
	base := func() map[string]any {
		return map[string]any{
			"registered": true, "globally_enabled": true,
			"min_tier": "community", "org_tier": "community",
			"org_override": nil, "license_override": nil,
		}
	}
	with := func(values map[string]any) map[string]any {
		result := base()
		for key, value := range values {
			result[key] = value
		}
		return result
	}
	return []oracleCase{
		// The money case of the frozen build: agent_context_runtime was an
		// explicit-purchase feature there, so registered + globally enabled +
		// tier-eligible, with NO override at all, was closed. The owner rule
		// "paid plans only" took it out of that set: planEnabledAcrCases holds
		// these inputs to Go's enabled_by_tier and to the frozen closed answer.
		{ID: "no_override_is_explicit_purchase_required", Input: base()},
		{ID: "enterprise_org_tier_still_explicit_purchase_required", Input: with(map[string]any{
			"min_tier": "community", "org_tier": "enterprise",
		})},
		{ID: "global_kill_switch", Input: with(map[string]any{"globally_enabled": false})},
		{ID: "missing_feature", Input: with(map[string]any{"registered": false})},
		{ID: "invalid_min_tier", Input: with(map[string]any{"min_tier": "invalid"})},
		{ID: "org_override_enabled", Input: with(map[string]any{
			"org_override": map[string]any{"enabled": true, "expires_at": nil},
		})},
		{ID: "org_override_disabled", Input: with(map[string]any{
			"org_override": map[string]any{"enabled": false, "expires_at": nil},
		})},
		{ID: "expired_override_falls_back_to_explicit_purchase_required", Input: with(map[string]any{
			"org_override": map[string]any{"enabled": true, "expires_at": "2026-07-23T12:00:00Z"},
		})},
		{ID: "license_enabled", Input: with(map[string]any{"license_override": true})},
		{ID: "license_disabled", Input: with(map[string]any{"license_override": false})},
	}
}

// planEnabledAcrCases are the frozen cases whose answer the owner rule "paid
// plans only" changed: with no grant and a tier at or above min_tier, Go opens
// agent_context_runtime by tier, where the frozen build answered
// explicit_purchase_required. Every other case stays compared field by field.
var planEnabledAcrCases = map[string]bool{
	"no_override_is_explicit_purchase_required":                 true,
	"enterprise_org_tier_still_explicit_purchase_required":      true,
	"expired_override_falls_back_to_explicit_purchase_required": true,
}

// TestGenericOracleMatchesFrozenPythonForAcrEntitlement compares every case
// with the frozen Python answer and requires the plan-enabled cases to differ
// in exactly allowed and reason, with the frozen reason still
// explicit_purchase_required and Go's answer enabled_by_tier.
func TestGenericOracleMatchesFrozenPythonForAcrEntitlement(t *testing.T) {
	cases := acrEntitlementOracleCases()
	divergences := oracleDivergences(t, "acr/entitlements/agent-context-runtime", cases,
		func(t *testing.T, input map[string]any) any { return buildAcrEntitlementDecisionForOracle(t, input) }, nil)
	var expected []divergenceRead
	for _, c := range cases {
		if !planEnabledAcrCases[c.ID] {
			continue
		}
		expected = append(expected, divergenceRead{c.ID, "allowed"}, divergenceRead{c.ID, "reason"})
		if got := buildAcrEntitlementDecisionForOracle(t, c.Input); !got.Allowed || got.Reason != licensing.ReasonEnabledByTier {
			t.Errorf("case %q: go %+v, want allowed by enabled_by_tier", c.ID, got)
		}
	}
	if len(expected) != 2*len(planEnabledAcrCases) {
		t.Fatalf("planEnabledAcrCases names %d cases, the case list holds %d of them", len(planEnabledAcrCases), len(expected)/2)
	}
	requireDivergencesAre(t, divergences, expected...)
	for _, message := range divergences {
		if strings.Contains(message, `, field "reason":`) && !strings.Contains(message, `"explicit_purchase_required"`) {
			t.Errorf("a plan-enabled case's frozen reason is not explicit_purchase_required: %s", message)
		}
	}
}
