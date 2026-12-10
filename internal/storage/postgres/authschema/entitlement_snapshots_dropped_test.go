package authschema

import "testing"

// ACP-ADR-07 is superseded: the grant declaration names no entitlement_snapshots row (migration 0062 drops the table).
func TestRuntimePostureDeclaresNoEntitlementSnapshots(t *testing.T) {
	if _, declared := postureByTable(t)["entitlement_snapshots"]; declared {
		t.Fatal("RuntimePosture still declares entitlement_snapshots; the table is dropped by migration 0062")
	}
}
