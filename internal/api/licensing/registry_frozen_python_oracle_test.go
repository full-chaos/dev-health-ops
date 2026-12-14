package licensing

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/programoracle"
)

// goOnlyDecisionKeys are decision keys added after the frozen Python build: its
// api tree is deleted, so no newer Python build can record them, and the Go
// registry is their only source. They are not in the tier feature registry, so
// licenses and billing entitlements stay byte-identical to the frozen answers.
// The frozen answer must not hold them, so this allowance cannot hide a drift.
var goOnlyDecisionKeys = map[string]bool{"acr_service_model": true, "platform_model_fallback": true}

// planTierFeatures are tier features the frozen build enabled at no tier
// (agent_context_runtime was an explicit-purchase feature there) and the owner
// rule "paid plans only" enables from the tier named here. The frozen answer
// must hold false at every tier and Go true exactly from that tier, so the
// allowance cannot hide a drift; every other feature compares as before.
var planTierFeatures = map[string]string{"agent_context_runtime": TierTeam}

// TestTierFeaturesMatchFrozenPython holds the Go registry, limits and
// decision keys to the frozen Python ones, value and order.
func TestTierFeaturesMatchFrozenPython(t *testing.T) {
	output := frozenPython(t, "tier-registry.golden.json", programoracle.Program{Name: "tier registry"})[0]
	var want struct {
		Features     map[string][][2]any
		Limits       map[string][3]int64
		DecisionKeys []string `json:"decision_keys"`
	}
	if err := json.Unmarshal([]byte(output), &want); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(want.Features) != len(TierOrder) {
		t.Fatalf("python tiers = %d, go %d", len(want.Features), len(TierOrder))
	}
	for _, tier := range TierOrder {
		got := FeaturesForTier(tier)
		if len(got) != len(want.Features[tier]) {
			t.Fatalf("%s: %d features, python %d", tier, len(got), len(want.Features[tier]))
		}
		for index, feature := range got {
			frozen := want.Features[tier][index]
			if from, planned := planTierFeatures[feature.Key]; planned && feature.Key == frozen[0] {
				tierRank, _ := TierRank(tier)
				fromRank, _ := TierRank(from)
				if frozen[1] != false || feature.Enabled != (tierRank >= fromRank) {
					t.Errorf("%s #%d: go %v, python %v; want python false and go enabled from %s", tier, index, feature, frozen, from)
				}
				continue
			}
			if feature.Key != want.Features[tier][index][0] || feature.Enabled != want.Features[tier][index][1] {
				t.Errorf("%s #%d: go %v, python %v", tier, index, feature, want.Features[tier][index])
			}
		}
		limits, _ := DefaultLimits(tier)
		if [3]int64{limits.Users, limits.Repos, limits.APIRate} != want.Limits[tier] {
			t.Errorf("%s limits: go %v, python %v", tier, limits, want.Limits[tier])
		}
	}
	var goKeys []string
	for _, key := range EntitlementDecisionKeys() {
		if !goOnlyDecisionKeys[key] {
			goKeys = append(goKeys, key)
		}
	}
	for _, key := range want.DecisionKeys {
		if goOnlyDecisionKeys[key] {
			t.Fatalf("%s is in the frozen Python decision keys, so it is not Go-only", key)
		}
	}
	if strings.Join(goKeys, ",") != strings.Join(want.DecisionKeys, ",") {
		t.Errorf("decision keys: go %v, python %v", EntitlementDecisionKeys(), want.DecisionKeys)
	}
	if !slices.Contains(EntitlementDecisionKeys(), "acr_service_model") {
		t.Errorf("decision keys %v lack acr_service_model", EntitlementDecisionKeys())
	}
}
