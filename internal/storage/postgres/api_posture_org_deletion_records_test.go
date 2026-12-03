package postgres

import "testing"

// CHAOS-11730: the api role inserts the org deletion record and may not change or remove it, under every switch and in
// both manifests readiness accepts (main and the reduced one of CHAOS-10867). No column grant widens it.
func TestAPIPostureGrantsOrgDeletionRecordsInsertOnly(t *testing.T) {
	want := TablePrivilege{"org_deletion_records", true, false, false}
	for _, switches := range apiSwitches() {
		base := APIPostureFor(switches[0], switches[1])
		for name, posture := range map[string]RolePosture{"main": base, "reduced": ReducedOrgAuthPosture(base)} {
			if got, ok := tableOfPosture(posture, "org_deletion_records"); !ok || got != want {
				t.Errorf("%v %s: org_deletion_records = %+v (declared %v), want %+v", switches, name, got, ok, want)
			}
			for _, column := range posture.ColumnScoped {
				if column.TableName == "org_deletion_records" {
					t.Errorf("%v %s: a column grant on org_deletion_records: %+v", switches, name, column)
				}
			}
		}
	}
}
