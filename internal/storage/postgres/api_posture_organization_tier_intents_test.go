package postgres

import "testing"

// CHAOS-14911: the api role inserts, reads and updates the tier intents and may not delete them, under every switch and
// in both manifests readiness accepts (main and the reduced one of CHAOS-10867). No column grant widens it.
func TestAPIPostureGrantsTierIntentsInsertSelectUpdateNoDelete(t *testing.T) {
	want := TablePrivilege{"organization_tier_intents", true, true, false}
	for _, switches := range apiSwitches() {
		base := APIPostureFor(switches[0], switches[1])
		for name, posture := range map[string]RolePosture{"main": base, "reduced": ReducedOrgAuthPosture(base)} {
			if got, ok := tableOfPosture(posture, "organization_tier_intents"); !ok || got != want {
				t.Errorf("%v %s: organization_tier_intents = %+v (declared %v), want %+v", switches, name, got, ok, want)
			}
			for _, column := range posture.ColumnScoped {
				if column.TableName == "organization_tier_intents" {
					t.Errorf("%v %s: a column grant on organization_tier_intents: %+v", switches, name, column)
				}
			}
		}
	}
}
